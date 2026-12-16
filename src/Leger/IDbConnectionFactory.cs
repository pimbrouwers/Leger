namespace Leger;

/// <summary>
/// IDbConnectionFactory extensions.
/// </summary>
public static class IDbConnectionFactoryExtensions {
    /// <summary>
    /// Executes a command.
    /// </summary>
    public static void Execute(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var connection = connectionFactory.CreateConnection();
        connection.Execute(commandText, dbParams, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command many times.
    /// </summary>
    public static void ExecuteMany(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        IEnumerable<DbParams> paramList,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var connection = connectionFactory.CreateConnection();
        connection.ExecuteMany(commandText, paramList, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command and returns a scalar.
    /// </summary>
    public static object? Scalar(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var connection = connectionFactory.CreateConnection();
        return connection.Scalar(commandText, dbParams, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/>.
    /// </summary>
    public static IEnumerable<T> Query<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var connection = connectionFactory.CreateConnection();
        return connection.Query(commandText, dbParams, map, commandBehavior, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/>.
    /// </summary>
    public static IEnumerable<T> Query<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var connection = connectionFactory.CreateConnection();
        return connection.Query(commandText, map, commandBehavior, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/>.
    /// </summary>
    public static T QuerySingle<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var connection = connectionFactory.CreateConnection();
        return connection.QuerySingle(commandText, dbParams, map, commandBehavior, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/>.
    /// </summary>
    public static T QuerySingle<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var connection = connectionFactory.CreateConnection();
        return connection.QuerySingle(commandText, map, commandBehavior, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type <typeparamref name="T"/>.
    /// </summary>
    public static T Read<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var connection = connectionFactory.CreateConnection();
        return connection.Read(commandText, dbParams, map, commandBehavior, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type <typeparamref name="T"/>.
    /// </summary>
    public static T Read<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) =>
        connectionFactory.Read(commandText, [], map, commandBehavior, commandType, commandTimeout);
}
