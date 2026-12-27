/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package pl.net.was.trino.git;

import io.trino.spi.TrinoException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;

/**
 * Linear-time Unicode code-point NFA matcher for Git-style path globs ({@code *}, {@code **}, {@code ?}, {@code [...]}).
 * Evaluates in O(patternLength * pathLength) worst-case time without backtracking.
 */
final class GlobMatcher
{
    private final List<State> states;

    private GlobMatcher(List<State> states)
    {
        this.states = List.copyOf(states);
    }

    static GlobMatcher compile(String glob)
    {
        if (glob == null || glob.isEmpty()) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Path glob must not be empty");
        }
        if (glob.length() > GrepTableFunctionReader.MAX_PATTERN_LENGTH) {
            throw new TrinoException(
                    INVALID_FUNCTION_ARGUMENT,
                    "Path glob exceeds maximum length of %d characters".formatted(GrepTableFunctionReader.MAX_PATTERN_LENGTH));
        }

        List<State> states = new ArrayList<>();
        int i = 0;
        int len = glob.length();
        while (i < len) {
            int cp = glob.codePointAt(i);
            if (cp == '*') {
                if (i + 1 < len && glob.charAt(i + 1) == '*') {
                    if (i + 2 < len && glob.charAt(i + 2) == '/') {
                        // "**/": zero directories (skip 2 states) or one-or-more directories ending in '/'
                        states.add(State.doubleStarSlashStart());
                        states.add(State.doubleStarSlashBody());
                        i += 3;
                    }
                    else {
                        states.add(State.doubleStar());
                        i += 2;
                    }
                }
                else {
                    states.add(State.star());
                    i++;
                }
            }
            else if (cp == '?') {
                states.add(State.anyNonSlash());
                i++;
            }
            else if (cp == '[') {
                int close = findClassEnd(glob, i + 1);
                if (close < 0) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Unclosed character class in path glob: " + glob);
                }
                CharClass charClass = parseCharClass(glob, i + 1, close);
                states.add(State.charClass(charClass));
                i = close + 1;
            }
            else {
                states.add(State.literal(cp));
                i += Character.charCount(cp);
            }
        }
        return new GlobMatcher(states);
    }

    boolean matches(String path)
    {
        int stateCount = states.size();
        boolean[] current = new boolean[stateCount + 1];
        boolean[] next = new boolean[stateCount + 1];
        current[0] = true;
        expandEpsilon(current);

        for (int idx = 0; idx < path.length(); ) {
            int cp = path.codePointAt(idx);
            idx += Character.charCount(cp);
            Arrays.fill(next, false);
            boolean anyActive = false;
            for (int s = 0; s < stateCount; s++) {
                if (!current[s]) {
                    continue;
                }
                State state = states.get(s);
                switch (state.kind) {
                    case LITERAL -> {
                        if (cp == state.literal) {
                            next[s + 1] = true;
                            anyActive = true;
                        }
                    }
                    case ANY_NON_SLASH -> {
                        if (cp != '/') {
                            next[s + 1] = true;
                            anyActive = true;
                        }
                    }
                    case CHAR_CLASS -> {
                        if (cp != '/' && state.charClass.matches(cp)) {
                            next[s + 1] = true;
                            anyActive = true;
                        }
                    }
                    case STAR -> {
                        if (cp != '/') {
                            next[s] = true;
                            anyActive = true;
                        }
                    }
                    case DOUBLE_STAR -> {
                        next[s] = true;
                        anyActive = true;
                    }
                    case DOUBLE_STAR_SLASH_START -> {
                        // purely epsilon state; handled by expandEpsilon
                    }
                    case DOUBLE_STAR_SLASH_BODY -> {
                        next[s] = true;
                        if (cp == '/') {
                            next[s + 1] = true;
                        }
                        anyActive = true;
                    }
                }
            }
            if (!anyActive) {
                return false;
            }
            expandEpsilon(next);
            boolean[] swap = current;
            current = next;
            next = swap;
        }
        return current[stateCount];
    }

    private void expandEpsilon(boolean[] active)
    {
        int stateCount = states.size();
        for (int s = 0; s < stateCount; s++) {
            if (!active[s]) {
                continue;
            }
            switch (states.get(s).kind) {
                case STAR, DOUBLE_STAR -> active[s + 1] = true;
                case DOUBLE_STAR_SLASH_START -> {
                    active[s + 1] = true;
                    active[s + 2] = true;
                }
                default -> {}
            }
        }
    }

    private static int findClassEnd(String glob, int start)
    {
        int i = start;
        if (i < glob.length() && (glob.charAt(i) == '!' || glob.charAt(i) == '^')) {
            i++;
        }
        if (i < glob.length() && glob.charAt(i) == ']') {
            i++;
        }
        return glob.indexOf(']', i);
    }

    private static CharClass parseCharClass(String glob, int start, int end)
    {
        int i = start;
        boolean negated = false;
        if (i < end && (glob.charAt(i) == '!' || glob.charAt(i) == '^')) {
            negated = true;
            i++;
        }
        if (i >= end) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Empty character class in path glob: " + glob);
        }
        List<CodePointRange> ranges = new ArrayList<>();
        while (i < end) {
            int low = glob.codePointAt(i);
            int lowLen = Character.charCount(low);
            int afterLow = i + lowLen;
            if (afterLow + 1 < end && glob.charAt(afterLow) == '-') {
                int high = glob.codePointAt(afterLow + 1);
                if (high < low) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid character range in path glob: " + glob);
                }
                ranges.add(new CodePointRange(low, high));
                i = afterLow + 1 + Character.charCount(high);
            }
            else {
                ranges.add(new CodePointRange(low, low));
                i = afterLow;
            }
        }
        return new CharClass(negated, List.copyOf(ranges));
    }

    private enum StateKind
    {
        LITERAL,
        ANY_NON_SLASH,
        CHAR_CLASS,
        STAR,
        DOUBLE_STAR,
        DOUBLE_STAR_SLASH_START,
        DOUBLE_STAR_SLASH_BODY,
    }

    private record State(StateKind kind, int literal, CharClass charClass)
    {
        static State literal(int codePoint)
        {
            return new State(StateKind.LITERAL, codePoint, null);
        }

        static State anyNonSlash()
        {
            return new State(StateKind.ANY_NON_SLASH, 0, null);
        }

        static State charClass(CharClass charClass)
        {
            return new State(StateKind.CHAR_CLASS, 0, charClass);
        }

        static State star()
        {
            return new State(StateKind.STAR, 0, null);
        }

        static State doubleStar()
        {
            return new State(StateKind.DOUBLE_STAR, 0, null);
        }

        static State doubleStarSlashStart()
        {
            return new State(StateKind.DOUBLE_STAR_SLASH_START, 0, null);
        }

        static State doubleStarSlashBody()
        {
            return new State(StateKind.DOUBLE_STAR_SLASH_BODY, 0, null);
        }
    }

    private record CodePointRange(int low, int high) {}

    private record CharClass(boolean negated, List<CodePointRange> ranges)
    {
        boolean matches(int codePoint)
        {
            boolean matched = false;
            for (CodePointRange range : ranges) {
                if (codePoint >= range.low && codePoint <= range.high) {
                    matched = true;
                    break;
                }
            }
            return negated != matched;
        }
    }
}
