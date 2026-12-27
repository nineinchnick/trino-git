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

import com.google.inject.Binder;
import com.google.inject.Scopes;
import io.airlift.configuration.AbstractConfigurationAwareModule;
import io.trino.plugin.base.security.AllowAllSecurityModule;
import io.trino.plugin.base.security.ConnectorAccessControlModule;
import io.trino.plugin.base.security.FileBasedAccessControlModule;
import io.trino.plugin.base.security.ReadOnlyAccessControl;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorSecurityContext;
import io.trino.spi.connector.SchemaRoutineName;

public class GitSecurityModule
        extends AbstractConfigurationAwareModule
{
    @Override
    protected void setup(Binder binder)
    {
        install(new ConnectorAccessControlModule());
        switch (buildConfigObject(GitSecurityConfig.class).getSecuritySystem()) {
            case SYSTEM -> {
                // do not bind ConnectorAccessControl so Trino uses system security
            }
            case ALLOW_ALL -> install(new AllowAllSecurityModule());
            case READ_ONLY -> binder.bind(ConnectorAccessControl.class).to(GitReadOnlyAccessControl.class).in(Scopes.SINGLETON);
            case FILE -> install(new FileBasedAccessControlModule());
        }
    }

    /**
     * Extends Trino's {@link ReadOnlyAccessControl} to allow executing the connector's read-only scalar
     * and table functions while continuing to deny all DDL, DML, and write procedures.
     */
    private static final class GitReadOnlyAccessControl
            extends ReadOnlyAccessControl
    {
        @Override
        public boolean canExecuteFunction(ConnectorSecurityContext context, SchemaRoutineName function)
        {
            return true;
        }

        @Override
        public boolean canCreateViewWithExecuteFunction(ConnectorSecurityContext context, SchemaRoutineName function)
        {
            return true;
        }
    }
}
