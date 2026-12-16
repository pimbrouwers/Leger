namespace Leger;

/// <summary>
/// IDbConnectionFactory extensions.
/// </summary>
public static class IDbConnectionFactoryAsyncExtensions {
    /// <summary>
    /// Executes a command asynchronously.
    /// </summary>
    public static async Task ExecuteAsync(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var connection = connectionFactory.CreateConnection();
        await connection.ExecuteAsync(commandText, dbParams, commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command many times asynchronously.
    /// </summary>
    public static async Task ExecuteManyAsync(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        IEnumerable<DbParams> paramList,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var connection = connectionFactory.CreateConnection();
        await connection.ExecuteManyAsync(commandText, paramList, commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command and returns a scalar asynchronously.
    /// </summary>
    public static async Task<object?> ScalarAsync(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var connection = connectionFactory.CreateConnection();
        return await connection.ScalarAsync(commandText, dbParams, commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<IEnumerable<T>> QueryAsync<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var connection = connectionFactory.CreateConnection();
        return await connection.QueryAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<IEnumerable<T>> QueryAsync<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var connection = connectionFactory.CreateConnection();
        return await connection.QueryAsync(commandText, map, commandBehavior, commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<T> QuerySingleAsync<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var connection = connectionFactory.CreateConnection();
        return await connection.QuerySingleAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<T> QuerySingleAsync<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var connection = connectionFactory.CreateConnection();
        return await connection.QuerySingleAsync(commandText, map, commandBehavior, commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<T> ReadAsync<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var connection = connectionFactory.CreateConnection();
        return await connection.ReadAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static Task<T> ReadAsync<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) =>
        connectionFactory.ReadAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, ct);

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<T> ReadAsync<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, Task<T>> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var connection = connectionFactory.CreateConnection();
        return await connection.ReadAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static Task<T> ReadAsync<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        Func<IDataReader, Task<T>> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) =>
        connectionFactory.ReadAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, ct);


    /// <summary>
    /// Streams the results of a command asynchronously.
    /// </summary>
    /// <typeparam name="T"></typeparam>
    /// <param name="connectionFactory"></param>
    /// <param name="commandText"></param>
    /// <param name="dbParams"></param>
    /// <param name="map"></param>
    /// <param name="commandBehavior"></param>
    /// <param name="commandType"></param>
    /// <param name="commandTimeout"></param>
    /// <param name="ct"></param>
    /// <returns></returns>
    public static async IAsyncEnumerable<T> StreamAsync<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        [EnumeratorCancellation]
        CancellationToken ct = default) {
        using var connection = connectionFactory.CreateConnection();
        await foreach (var item in connection.StreamAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct)) {
            yield return item;
        }
    }

    /// <summary>
    /// Streams the results of a command asynchronously.
    /// </summary>
    /// <typeparam name="T"></typeparam>
    /// <param name="connectionFactory"></param>
    /// <param name="commandText"></param>
    /// <param name="map"></param>
    /// <param name="commandBehavior"></param>
    /// <param name="commandType"></param>
    /// <param name="commandTimeout"></param>
    /// <param name="ct"></param>
    /// <returns></returns>
    public static async IAsyncEnumerable<T> StreamAsync<T>(
        this IDbConnectionFactory connectionFactory,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        [EnumeratorCancellation]
        CancellationToken ct = default) {
        using var connection = connectionFactory.CreateConnection();
        await foreach (var item in connection.StreamAsync(commandText, map, commandBehavior, commandType, commandTimeout, ct)) {
            yield return item;
        }
    }
}
