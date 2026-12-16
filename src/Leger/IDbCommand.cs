namespace Leger;

/// <summary>
/// Extensions for <see cref="IDbCommand"/>.
/// </summary>
public static class IDbCommandExtensions {
    internal const int DefaultTimeout = 30;

    /// <summary>
    /// Executes a command.
    /// </summary>
    public static void Execute(
        this IDbCommand command,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = DefaultTimeout) {
        command.Prepare(commandText, dbParams ?? [], commandType, commandTimeout);
        command.TryOpenConnection();

        try {
            command.ExecuteNonQuery();
        }
        catch (Exception ex) {
            throw new DatabaseExecutionException(DatabaseErrorCode.CouldNotExecuteNonQuery, ex);
        }
    }

    /// <summary>
    /// Executes a command many times.
    /// </summary>
    public static void ExecuteMany(
        this IDbCommand command,
        string commandText,
        IEnumerable<DbParams> paramList,
        CommandType commandType = CommandType.Text,
        int commandTimeout = DefaultTimeout) {
        command.Prepare(commandText, [], commandType, commandTimeout);
        command.TryOpenConnection();

        try {
            foreach (var param in paramList) {
                command.SetDbParams(param);
                command.ExecuteNonQuery();
            }
        }
        catch (Exception ex) {
            throw new DatabaseExecutionException(DatabaseErrorCode.CouldNotExecuteNonQuery, ex);
        }
    }

    /// <summary>
    /// Executes a command and returns a scalar.
    /// </summary>
    public static object? Scalar(
        this IDbCommand command,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = DefaultTimeout) {
        command.Prepare(commandText, dbParams ?? [], commandType, commandTimeout);
        command.TryOpenConnection();

        try {
            var result = command.ExecuteScalar();

            if (result == DBNull.Value) {
                return null;
            }

            return result;
        }
        catch (Exception ex) {
            throw new DatabaseExecutionException(DatabaseErrorCode.CouldNotExecuteScalar, ex);
        }
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/>.
    /// </summary>
    public static IEnumerable<T> Query<T>(
        this IDbCommand command,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = DefaultTimeout) {
        command.Prepare(commandText, dbParams, commandType, commandTimeout);
        command.TryOpenConnection();

        using var rd = command.TryExecuteReader(commandBehavior);

        try {
            return rd.Map(map) ?? [];
        }
        catch (Exception ex) {
            if (ex is DatabaseReadFieldException) {
                throw;
            }

            throw new DatabaseExecutionException(DatabaseErrorCode.CouldNotMapDataReader, ex);
        }
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/>.
    /// </summary>
    public static IEnumerable<T> Query<T>(
        this IDbCommand command,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = DefaultTimeout) =>
        command.Query(commandText, [], map, commandBehavior, commandType, commandTimeout);

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/>.
    /// </summary>
    public static T QuerySingle<T>(
        this IDbCommand command,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = DefaultTimeout) {
        command.Prepare(commandText, dbParams, commandType, commandTimeout);
        command.TryOpenConnection();

        using var rd = command.TryExecuteReader(commandBehavior);

        try {
            return rd.MapFirst(map);
        }
        catch (Exception ex) {
            if (ex is DatabaseReadFieldException) {
                throw;
            }

            throw new DatabaseExecutionException(DatabaseErrorCode.CouldNotMapDataReaderFirst, ex);
        }
    }

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/>.
    /// </summary>
    public static T QuerySingle<T>(
        this IDbCommand command,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = DefaultTimeout) =>
        command.QuerySingle(commandText, [], map, commandBehavior, commandType, commandTimeout);

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type <typeparamref name="T"/>.
    /// </summary>
    public static T Read<T>(
        this IDbCommand command,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = DefaultTimeout) {
        command.Prepare(commandText, dbParams, commandType, commandTimeout);
        command.TryOpenConnection();

        using var rd = command.TryExecuteReader(commandBehavior);

        try {
            return map(rd);
        }
        catch (Exception ex) {
            if (ex is DatabaseReadFieldException) {
                throw;
            }

            throw new DatabaseExecutionException(DatabaseErrorCode.CouldNotMapDataReader, ex);
        }
    }

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type <typeparamref name="T"/>.
    /// </summary>
    public static T Read<T>(
        this IDbCommand command,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = DefaultTimeout) =>
        command.Read(commandText, [], map, commandBehavior, commandType, commandTimeout);

    internal static void Prepare(
        this IDbCommand command,
        string commandText,
        DbParams dbParams,
        CommandType commandType,
        int commandTimeout) {
        if (commandText is null) {
            throw new DatabaseExecutionException(DatabaseErrorCode.NoCommandText);
        }

        if (!Enum.IsDefined(typeof(CommandType), commandType)) {
            throw new DatabaseExecutionException(DatabaseErrorCode.InvalidCommandType);
        }

        if (commandTimeout < 0) {
            commandTimeout = DefaultTimeout; // reset to default
        }

        command.CommandType = commandType;
        command.CommandText = commandText;
        command.SetDbParams(dbParams);
        command.CommandTimeout = commandTimeout;
    }

    internal static void SetDbParams(this IDbCommand command, DbParams param) {
        command.Parameters.Clear();

        if (param != null) {
            foreach (var p in param) {
                var commandParam = command.CreateParameter();
                commandParam.ParameterName = p.Key;

                if (p.Value is DbTypeParam dbTypeParam) {
                    commandParam.DbType = dbTypeParam.DbType;
                    commandParam.Value = dbTypeParam.Value ?? DBNull.Value;
                }
                else {
                    commandParam.Value = p.Value ?? DBNull.Value;
                }

                command.Parameters.Add(commandParam);
            }
        }
    }

    private static IDataReader TryExecuteReader(
        this IDbCommand command,
        CommandBehavior commandBehavior) {
        command.TryOpenConnection();

        try {
            return command.ExecuteReader(commandBehavior);
        }
        catch (Exception ex) {
            if (ex is DatabaseReadFieldException) {
                throw;
            }

            throw new DatabaseExecutionException(DatabaseErrorCode.CouldNotExecuteReader, ex);
        }
    }

    private static void TryOpenConnection(this IDbCommand command) {
        if (command.Connection is IDbConnection connection) {
            connection.TryOpen();
        }
        else {
            throw new DatabaseConnectionException();
        }
    }
}
