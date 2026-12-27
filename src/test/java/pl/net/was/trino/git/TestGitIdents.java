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

import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.type.ArrayType;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.PersonIdent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.time.ZoneOffset.UTC;
import static org.assertj.core.api.Assertions.assertThat;
import static pl.net.was.trino.git.TestingPageSources.emptyDynamicFilter;
import static pl.net.was.trino.git.TestingPageSources.readRows;

public class TestGitIdents
{
    @Test
    public void testGroupsIdentitiesUsingMailmap(@TempDir Path tempDir)
            throws Exception
    {
        Path source = tempDir.resolve("source");
        try (Git git = Git.init().setDirectory(source.toFile()).setInitialBranch("main").call()) {
            commit(git, "joe", "joe@laptop.local");
            // linked only through the mailmap
            commit(git, "Joe Developer", "joe@example.com");
            // linked by using the same email with another name
            commit(git, "J. Developer", "joe@example.com");
            commit(git, "Ann", "ann@example.com");
            Files.writeString(source.resolve(".mailmap"), "Joe Developer <joe@example.com> <joe@laptop.local>\n");
            git.add().addFilepattern(".mailmap").call();
            commit(git, "Ann", "ann@example.com");
        }

        GitRepositoryManager repositoryManager = new GitRepositoryManager(new GitConfig()
                .setUrl(source.toUri())
                .setCacheDirectory(tempDir.resolve("cache").toFile()));
        List<GitColumnHandle> columns = List.of(
                new GitColumnHandle("email", VARCHAR, 0),
                new GitColumnHandle("name", VARCHAR, 1),
                new GitColumnHandle("extra_emails", new ArrayType(VARCHAR), 2),
                new GitColumnHandle("extra_names", new ArrayType(VARCHAR), 3));
        List<List<Object>> rows;
        try (Git repo = repositoryManager.getRepository("default", Snapshot.latest(0))) {
            ConnectorPageSource pageSource = new IdentsTable().createPageSource(
                    columns,
                    repo,
                    repo.getRepository().getRefDatabase().getRefs(),
                    Optional.empty(),
                    Optional.empty(),
                    emptyDynamicFilter(),
                    MemoryContext.NO_LIMIT);
            rows = readRows(pageSource, columns);
        }
        finally {
            repositoryManager.close();
        }
        assertThat(rows).containsExactlyInAnyOrder(
                List.of("joe@example.com", "Joe Developer", List.of("joe@laptop.local"), List.of("J. Developer", "joe")),
                List.of("ann@example.com", "Ann", List.of(), List.of()));
    }

    @Test
    public void testMailmapFormat4DisambiguationEmptyValuesAndCaseInsensitiveEmails(@TempDir Path tempDir)
            throws Exception
    {
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call()) {
            Files.writeString(tempDir.resolve(".mailmap"),
                    """
                    Joe R. Developer <joe@example.com> Joe <bugs@example.com>
                    Jane Doe <jane@example.com> Jane <bugs@example.com>
                    """);
            git.add().addFilepattern(".mailmap").call();
            commit(git, "Joe", "bugs@example.com");
            commit(git, "Jane", "bugs@example.com");
            commit(git, "", "one@example.com");
            commit(git, "", "two@example.com");
            commit(git, "Carol", "Carol@Example.com");
            commit(git, "C. Smith", "carol@example.com");

            Mailmap mailmap = Mailmap.read(git.getRepository(), git.getRepository().getRefDatabase().getRefs());
            List<Identities.Group> groups = Identities.group(git.getRepository(), git.getRepository().getRefDatabase().getRefs(), mailmap);
            assertThat(groups).containsExactlyInAnyOrder(
                    new Identities.Group(new Mailmap.Identity("Joe R. Developer", "joe@example.com"), List.of("bugs@example.com"), List.of("Joe")),
                    new Identities.Group(new Mailmap.Identity("Jane Doe", "jane@example.com"), List.of("bugs@example.com"), List.of("Jane")),
                    new Identities.Group(new Mailmap.Identity("", "one@example.com"), List.of(), List.of()),
                    new Identities.Group(new Mailmap.Identity("", "two@example.com"), List.of(), List.of()),
                    new Identities.Group(new Mailmap.Identity("C. Smith", "Carol@Example.com"), List.of("carol@example.com"), List.of("Carol")));
        }
    }

    @Test
    public void testDeepIdentityChainDoesNotOverflowStack(@TempDir Path tempDir)
            throws Exception
    {
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call()) {
            for (int i = 0; i < 15_000; i++) {
                PersonIdent author = new PersonIdent("user" + i, "email" + i + "@example.com", Instant.ofEpochSecond(1_600_000_000L + i), UTC);
                PersonIdent committer = new PersonIdent("user" + (i + 1), "email" + i + "@example.com", Instant.ofEpochSecond(1_600_000_000L + i), UTC);
                git.commit().setMessage("c" + i).setAllowEmpty(true).setAuthor(author).setCommitter(committer).setSign(false).call();
            }
            List<Identities.Group> groups = Identities.group(git.getRepository(), git.getRepository().getRefDatabase().getRefs(), Mailmap.EMPTY);
            assertThat(groups).hasSize(1);
            assertThat(groups.getFirst().extraNames()).hasSize(15_000);
        }
    }

    private static void commit(Git git, String name, String email)
            throws Exception
    {
        PersonIdent ident = new PersonIdent(name, email, Instant.ofEpochSecond(1_600_000_000L), UTC);
        git.commit().setMessage(name).setAllowEmpty(true).setAuthor(ident).setCommitter(ident).setSign(false).call();
    }
}
