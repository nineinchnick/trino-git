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

import io.trino.spi.ErrorCode;
import io.trino.spi.ErrorCodeSupplier;
import io.trino.spi.ErrorType;

import static io.trino.spi.ErrorType.EXTERNAL;
import static io.trino.spi.ErrorType.USER_ERROR;

public enum GitErrorCode
        implements ErrorCodeSupplier
{
    GIT_CLONE_ERROR(0, EXTERNAL),
    GIT_FETCH_ERROR(1, EXTERNAL),
    GIT_OPEN_ERROR(2, EXTERNAL),
    GIT_READ_ERROR(3, EXTERNAL),
    GIT_REPOSITORY_NOT_FOUND(4, EXTERNAL),
    GIT_AUTHENTICATION_ERROR(5, EXTERNAL),
    GIT_WRITE_DISABLED(6, USER_ERROR),
    GIT_CONFLICT(7, USER_ERROR),
    GIT_NON_FAST_FORWARD(8, USER_ERROR),
    GIT_PROTECTED_BRANCH(9, USER_ERROR),
    GIT_MERGE_CONFLICT(10, USER_ERROR),
    GIT_PUSH_ERROR(11, EXTERNAL),
    GIT_INVALID_PATH(12, USER_ERROR),
    GIT_INVALID_REF(13, USER_ERROR),
    /**/;

    private final ErrorCode errorCode;

    GitErrorCode(int code, ErrorType type)
    {
        errorCode = new ErrorCode(code + 0x0600_0000, name(), type);
    }

    @Override
    public ErrorCode toErrorCode()
    {
        return errorCode;
    }
}
