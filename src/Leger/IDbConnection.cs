namespace Leger;

/// <summary>
/// Extensions for <see cref="IDbConnection"/>.
/// </summary>
public static class IDbConnectionExtensions {
    /// <summary>
    /// Executes a command.
    /// </summary>
    public static void Execute(
        this IDbConnection connection,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var command = connection.CreateCommand();
        command.Execute(commandText, dbParams, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command many times.
    /// </summary>
    public static void ExecuteMany(
        this IDbConnection connection,
        string commandText,
        IEnumerable<DbParams> paramList,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var command = connection.CreateCommand();
        command.ExecuteMany(commandText, paramList, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command and returns a scalar.
    /// </summary>
    public static object? Scalar(
        this IDbConnection connection,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var command = connection.CreateCommand();
        return command.Scalar(commandText, dbParams ?? [], commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/>.
    /// </summary>
    public static IEnumerable<T> Query<T>(
        this IDbConnection connection,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var command = connection.CreateCommand();
        return command.Query(commandText, dbParams, map, commandBehavior, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/>.
    /// </summary>
    public static IEnumerable<T> Query<T>(
        this IDbConnection connection,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) =>
        connection.Query(commandText, [], map, commandBehavior, commandType, commandTimeout);

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/>.
    /// </summary>
    public static T QuerySingle<T>(
        this IDbConnection connection,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var command = connection.CreateCommand();
        return command.QuerySingle(commandText, dbParams, map, commandBehavior, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/>.
    /// </summary>
    public static T QuerySingle<T>(
        this IDbConnection connection,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) =>
        connection.QuerySingle(commandText, [], map, commandBehavior, commandType, commandTimeout);

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type <typeparamref name="T"/>.
    /// </summary>
    public static T Read<T>(
        this IDbConnection connection,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var command = connection.CreateCommand();
        return command.Read(commandText, dbParams, map, commandBehavior, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/>.
    /// </summary>
    public static T Read<T>(
        this IDbConnection connection,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) =>
        connection.Read(commandText, [], map, commandBehavior, commandType, commandTimeout);

    /// <summary>
    /// Attempts to safely open the <see cref="IDbConnection"/> and begin a
    /// transaction.
    /// </summary>
    public static IDbTransaction CreateTransaction(this IDbConnection connection) {
        connection.TryOpen();
        try {
            return connection.BeginTransaction();
        }
        catch (Exception ex) {
            throw new DatabaseTransactionException("Could not begin transaction.", ex);
        }
    }

    internal static void TryOpen(this IDbConnection connection) {
        try {
            if (connection.State == ConnectionState.Closed) {
                connection.Open();
            }
        }
        catch (Exception ex) {
            throw new DatabaseConnectionException("Could not open connection.", ex);
        }

        if (connection.State != ConnectionState.Open) {
            throw new DatabaseConnectionException("Could not open connection.");
        }
    }
}
