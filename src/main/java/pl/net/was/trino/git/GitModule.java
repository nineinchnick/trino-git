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

import com.google.common.collect.ImmutableSet;
import com.google.inject.Binder;
import com.google.inject.Module;
import com.google.inject.Provides;
import com.google.inject.Scopes;
import com.google.inject.Singleton;
import io.trino.spi.connector.SystemTable;
import io.trino.spi.function.table.ConnectorTableFunction;
import io.trino.spi.procedure.Procedure;
import io.trino.spi.type.TypeManager;

import java.util.Set;

import static com.google.inject.multibindings.Multibinder.newSetBinder;
import static io.airlift.configuration.ConfigBinder.configBinder;

public class GitModule
        implements Module
{
    @Override
    public void configure(Binder binder)
    {
        binder.bind(GitConnector.class).in(Scopes.SINGLETON);
        binder.bind(GitMetadata.class).in(Scopes.SINGLETON);
        binder.bind(GitClient.class).in(Scopes.SINGLETON);
        binder.bind(GitSplitManager.class).in(Scopes.SINGLETON);
        binder.bind(GitPageSourceProvider.class).in(Scopes.SINGLETON);
        binder.bind(GitPageSinkProvider.class).in(Scopes.SINGLETON);
        binder.bind(RepositoryRegistry.class).in(Scopes.SINGLETON);
        binder.bind(GitRepositoryManager.class).in(Scopes.SINGLETON);
        binder.bind(RefreshGenerations.class).in(Scopes.SINGLETON);
        binder.bind(PinnedSnapshots.class).in(Scopes.SINGLETON);
        binder.bind(GitTableStatistics.class).in(Scopes.SINGLETON);
        binder.bind(GitFunctionProvider.class).in(Scopes.SINGLETON);
        binder.bind(GitSessionProperties.class).in(Scopes.SINGLETON);
        binder.bind(GitTracing.class).in(Scopes.SINGLETON);
        binder.bind(GitBranchAccessControl.class).in(Scopes.SINGLETON);
        binder.bind(GitSigningService.class).in(Scopes.SINGLETON);
        binder.bind(GitWriteGuard.class).in(Scopes.SINGLETON);
        binder.bind(GitWriter.class).in(Scopes.SINGLETON);
        binder.bind(RefreshProcedure.class).in(Scopes.SINGLETON);
        binder.bind(GitProcedures.class).in(Scopes.SINGLETON);
        newSetBinder(binder, SystemTable.class).addBinding().to(RepositoriesSystemTable.class).in(Scopes.SINGLETON);
        configBinder(binder).bindConfig(GitConfig.class);
    }

    @Provides
    @Singleton
    public Set<Procedure> createProcedures(GitProcedures procedures, RefreshProcedure refreshProcedure)
    {
        return ImmutableSet.<Procedure>builder()
                .add(refreshProcedure.get())
                .addAll(procedures.getProcedures())
                .build();
    }

    @Provides
    @Singleton
    public Set<ConnectorTableFunction> createTableFunctions(RepositoryRegistry registry, TypeManager typeManager)
    {
        return GitTableFunctions.createTableFunctions(registry::findSpec, typeManager);
    }
}
