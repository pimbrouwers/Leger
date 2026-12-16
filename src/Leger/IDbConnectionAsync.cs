namespace Leger;

/// <summary>
/// Async extensions for <see cref="IDbConnection"/>.
/// </summary>
public static class IDbConnectionAsyncExtensions {
    /// <summary>
    /// Executes a command asynchronously.
    /// </summary>
    public static async Task ExecuteAsync(
        this IDbConnection connection,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var command = connection.CreateCommand();
        await command.ExecuteAsync(commandText, dbParams ?? [], commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command many times asynchronously.
    /// </summary>
    public static async Task ExecuteManyAsync(
        this IDbConnection connection,
        string commandText,
        IEnumerable<DbParams> paramList,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var command = connection.CreateCommand();
        await command.ExecuteManyAsync(commandText, paramList, commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command and returns a scalar asynchronously.
    /// </summary>
    public static async Task<object?> ScalarAsync(
        this IDbConnection connection,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var command = connection.CreateCommand();
        return await command.ScalarAsync(commandText, dbParams ?? [], commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<IEnumerable<T>> QueryAsync<T>(
        this IDbConnection connection,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var command = connection.CreateCommand();
        return await command.QueryAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<IEnumerable<T>> QueryAsync<T>(
        this IDbConnection connection,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) =>
        await connection.QueryAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, ct);

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<T> QuerySingleAsync<T>(
        this IDbConnection connection,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var command = connection.CreateCommand();
        return await command.QuerySingleAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<T> QuerySingleAsync<T>(
        this IDbConnection connection,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) =>
        await connection.QuerySingleAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, ct);

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<T> ReadAsync<T>(
        this IDbConnection connection,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var command = connection.CreateCommand();
        return await command.ReadAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static Task<T> ReadAsync<T>(
        this IDbConnection connection,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) =>
        connection.ReadAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, ct);

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<T> ReadAsync<T>(
        this IDbConnection connection,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, Task<T>> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        using var command = connection.CreateCommand();
        return await command.ReadAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
    }

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static Task<T> ReadAsync<T>(
        this IDbConnection connection,
        string commandText,
        Func<IDataReader, Task<T>> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) =>
        connection.ReadAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, ct);

    /// <summary>
    /// Streams the results of a command asynchronously.
    /// </summary>
    /// <typeparam name="T"></typeparam>
    /// <param name="connection"></param>
    /// <param name="commandText"></param>
    /// <param name="dbParams"></param>
    /// <param name="map"></param>
    /// <param name="commandBehavior"></param>
    /// <param name="commandType"></param>
    /// <param name="commandTimeout"></param>
    /// <param name="ct"></param>
    /// <returns></returns>
    public static async IAsyncEnumerable<T> StreamAsync<T>(
        this IDbConnection connection,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        [EnumeratorCancellation]
        CancellationToken ct = default) {
        using var command = connection.CreateCommand();
        await foreach (var item in command.StreamAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct)) {
            yield return item;
        }
    }

    /// <summary>
    /// Streams the results of a command asynchronously.
    /// </summary>
    /// <typeparam name="T"></typeparam>
    /// <param name="connection"></param>
    /// <param name="commandText"></param>
    /// <param name="map"></param>
    /// <param name="commandBehavior"></param>
    /// <param name="commandType"></param>
    /// <param name="commandTimeout"></param>
    /// <param name="ct"></param>
    /// <returns></returns>
    public static async IAsyncEnumerable<T> StreamAsync<T>(
        this IDbConnection connection,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        [EnumeratorCancellation]
        CancellationToken ct = default) {
        using var command = connection.CreateCommand();
        await foreach (var item in command.StreamAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, ct)) {
            yield return item;
        }
    }

    internal static async Task TryOpenAsync(this IDbConnection connection, CancellationToken cancellationToken = default) {
        try {
            if (connection.State == ConnectionState.Closed) {
                if (connection is DbConnection c) {
                    await c.OpenAsync(cancellationToken);
                }
                else {
                    connection.Open();
                }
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
