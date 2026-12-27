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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.airlift.json.JsonMapperProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.security.AccessDeniedException;
import io.trino.spi.security.ConnectorIdentity;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static org.eclipse.jgit.lib.Constants.R_HEADS;

/**
 * Optional rule-based branch-level write authorization loaded from {@code git.branch-access-control-file}.
 * Rules are evaluated top-to-bottom (first match wins), with default-deny when a policy file is configured.
 */
public final class GitBranchAccessControl
{
    public enum BranchPrivilege
    {
        WRITE,
        FORCE_PUSH,
        DELETE;

        static BranchPrivilege fromConfigValue(String raw)
        {
            requireNonNull(raw, "privilege is null");
            return switch (raw.strip().toLowerCase(ENGLISH)) {
                case "write" -> WRITE;
                case "force_push" -> FORCE_PUSH;
                case "delete" -> DELETE;
                default -> throw new IllegalArgumentException("Unknown branch privilege: " + raw);
            };
        }
    }

    private static final JsonMapper STRICT_MAPPER = new JsonMapperProvider().get().rebuild()
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .build();
    private static final GitBranchAccessControl ALLOW_ALL = new GitBranchAccessControl(false, List.of());

    private final boolean enforced;
    private final List<CompiledRule> rules;

    @Inject
    public GitBranchAccessControl(GitConfig config)
    {
        requireNonNull(config, "config is null");
        if (config.getBranchAccessControlFile() == null) {
            this.enforced = false;
            this.rules = List.of();
        }
        else {
            this.enforced = true;
            this.rules = loadRules(config.getBranchAccessControlFile().toPath());
        }
    }

    private GitBranchAccessControl(boolean enforced, List<CompiledRule> rules)
    {
        this.enforced = enforced;
        this.rules = ImmutableList.copyOf(rules);
    }

    public static GitBranchAccessControl allowAll()
    {
        return ALLOW_ALL;
    }

    public static GitBranchAccessControl fromFile(Path file)
    {
        return new GitBranchAccessControl(true, loadRules(file));
    }

    public boolean isEnforced()
    {
        return enforced;
    }

    public void checkCanMutateBranch(
            ConnectorSession session,
            String schemaName,
            String fullRefName,
            boolean isDelete,
            boolean isForce)
    {
        requireNonNull(session, "session is null");
        requireNonNull(schemaName, "schemaName is null");
        requireNonNull(fullRefName, "fullRefName is null");
        if (!enforced || !fullRefName.startsWith(R_HEADS)) {
            return;
        }
        BranchPrivilege required = isDelete
                ? BranchPrivilege.DELETE
                : (isForce ? BranchPrivilege.FORCE_PUSH : BranchPrivilege.WRITE);
        String shortBranch = fullRefName.substring(R_HEADS.length());
        ConnectorIdentity identity = session.getIdentity();
        for (CompiledRule rule : rules) {
            if (!rule.matches(identity, schemaName, fullRefName, shortBranch, required)) {
                continue;
            }
            if (rule.allow()) {
                return;
            }
            throw new AccessDeniedException(
                    "user '%s' is not allowed to %s branch '%s' in schema '%s'"
                            .formatted(identity.getUser(), required.name().toLowerCase(ENGLISH), shortBranch, schemaName));
        }
        throw new AccessDeniedException(
                "user '%s' is not allowed to %s branch '%s' in schema '%s'"
                        .formatted(identity.getUser(), required.name().toLowerCase(ENGLISH), shortBranch, schemaName));
    }

    static List<CompiledRule> loadRules(Path file)
    {
        String json;
        try {
            json = Files.readString(file);
        }
        catch (IOException e) {
            throw new IllegalArgumentException("Failed to read git.branch-access-control-file: " + file, e);
        }
        PolicyDocument document;
        try {
            document = STRICT_MAPPER.readValue(json, PolicyDocument.class);
        }
        catch (IOException e) {
            throw new IllegalArgumentException("Invalid JSON in git.branch-access-control-file " + file + ": " + e.getMessage(), e);
        }
        checkArgument(document != null && document.rules() != null, "git.branch-access-control-file must contain a 'rules' array");
        ImmutableList.Builder<CompiledRule> compiled = ImmutableList.builder();
        for (PolicyRule rule : document.rules()) {
            checkArgument(rule != null, "Branch access control rule must not be null");
            checkArgument(rule.allow() != null, "Branch access control rule must specify 'allow'");
            Optional<Pattern> userPattern = Optional.ofNullable(rule.user()).map(Pattern::compile);
            Optional<Pattern> groupPattern = Optional.ofNullable(rule.group()).map(Pattern::compile);
            Optional<Pattern> schemaPattern = Optional.ofNullable(rule.schema()).map(Pattern::compile);
            Optional<String> branchPattern = Optional.ofNullable(rule.branch()).map(String::strip);
            Optional<GlobMatcher> branchMatcher = branchPattern.map(pattern -> {
                checkArgument(!pattern.isEmpty(), "Branch pattern must not be blank");
                return GlobMatcher.compile(pattern);
            });
            boolean branchMatchesFullRef = branchPattern.map(pattern -> pattern.startsWith(R_HEADS)).orElse(false);
            Set<BranchPrivilege> privileges;
            if (rule.privileges() == null) {
                privileges = ImmutableSet.of(BranchPrivilege.WRITE, BranchPrivilege.FORCE_PUSH, BranchPrivilege.DELETE);
            }
            else {
                checkArgument(!rule.privileges().isEmpty(), "Branch access control rule 'privileges' must not be empty");
                ImmutableSet.Builder<BranchPrivilege> privBuilder = ImmutableSet.builder();
                for (String priv : rule.privileges()) {
                    privBuilder.add(BranchPrivilege.fromConfigValue(priv));
                }
                privileges = privBuilder.build();
            }
            compiled.add(new CompiledRule(
                    userPattern,
                    groupPattern,
                    schemaPattern,
                    branchMatcher,
                    branchMatchesFullRef,
                    privileges,
                    rule.allow()));
        }
        return compiled.build();
    }

    record CompiledRule(
            Optional<Pattern> userPattern,
            Optional<Pattern> groupPattern,
            Optional<Pattern> schemaPattern,
            Optional<GlobMatcher> branchMatcher,
            boolean branchMatchesFullRef,
            Set<BranchPrivilege> privileges,
            boolean allow)
    {
        boolean matches(ConnectorIdentity identity, String schemaName, String fullRefName, String shortBranch, BranchPrivilege required)
        {
            if (!privileges.contains(required)) {
                return false;
            }
            if (userPattern.isPresent() && !userPattern.orElseThrow().matcher(identity.getUser()).matches()) {
                return false;
            }
            if (groupPattern.isPresent()) {
                Pattern groupRegex = groupPattern.orElseThrow();
                boolean groupMatched = identity.getGroups().stream().anyMatch(group -> groupRegex.matcher(group).matches());
                if (!groupMatched) {
                    return false;
                }
            }
            if (schemaPattern.isPresent() && !schemaPattern.orElseThrow().matcher(schemaName).matches()) {
                return false;
            }
            if (branchMatcher.isPresent()) {
                String candidate = branchMatchesFullRef ? fullRefName : shortBranch;
                return branchMatcher.orElseThrow().matches(candidate);
            }
            return true;
        }
    }

    record PolicyDocument(@JsonProperty("rules") List<PolicyRule> rules)
    {
        @JsonCreator
        PolicyDocument {}
    }

    record PolicyRule(
            @JsonProperty("user") String user,
            @JsonProperty("group") String group,
            @JsonProperty("schema") String schema,
            @JsonProperty("branch") String branch,
            @JsonProperty("privileges") List<String> privileges,
            @JsonProperty("allow") Boolean allow)
    {
        @JsonCreator
        PolicyRule {}
    }
}
