namespace Leger;

/// <summary>
/// IDbTransaction async extensions.
/// </summary>
public static class IDbTransactionAsyncExtensions {
    /// <summary>
    /// Executes a command asynchronously.
    /// </summary>
    public static async Task ExecuteAsync(
        this IDbTransaction transaction,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) {
        using var command = transaction.CreateTransactionCommand();
        await command.ExecuteAsync(commandText, dbParams, commandType, commandTimeout, cancellationToken);
    }

    /// <summary>
    /// Executes a command many times asynchronously.
    /// </summary>
    public static async Task ExecuteManyAsync(
        this IDbTransaction transaction,
        string commandText,
        IEnumerable<DbParams> paramList,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) {
        using var command = transaction.CreateTransactionCommand();
        await command.ExecuteManyAsync(commandText, paramList, commandType, commandTimeout, cancellationToken);
    }

    /// <summary>
    /// Executes a command and returns a scalar asynchronously.
    /// </summary>
    public static async Task<object?> ScalarAsync(
        this IDbTransaction transaction,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) {
        using var command = transaction.CreateTransactionCommand();
        return await command.ScalarAsync(commandText, dbParams ?? [], commandType, commandTimeout, cancellationToken);
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<IEnumerable<T>> QueryAsync<T>(
        this IDbTransaction transaction,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) {
        using var command = transaction.CreateTransactionCommand();
        return await command.QueryAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, cancellationToken);
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<IEnumerable<T>> QueryAsync<T>(
        this IDbTransaction transaction,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) =>
        await transaction.QueryAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, cancellationToken);

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<T> QuerySingleAsync<T>(
        this IDbTransaction transaction,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) {
        using var command = transaction.CreateTransactionCommand();
        return await command.QuerySingleAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, cancellationToken);
    }

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<T> QuerySingleAsync<T>(
        this IDbTransaction transaction,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) =>
        await transaction.QuerySingleAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, cancellationToken);

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<T> ReadAsync<T>(
        this IDbTransaction transaction,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) {
        using var command = transaction.CreateTransactionCommand();
        return await command.ReadAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, cancellationToken);
    }

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static Task<T> ReadAsync<T>(
        this IDbTransaction transaction,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) =>
        transaction.ReadAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, cancellationToken);

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<T> ReadAsync<T>(
        this IDbTransaction transaction,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, Task<T>> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) {
        using var command = transaction.CreateTransactionCommand();
        return await command.ReadAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, cancellationToken);
    }

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static Task<T> ReadAsync<T>(
        this IDbTransaction transaction,
        string commandText,
        Func<IDataReader, Task<T>> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) =>
        transaction.ReadAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, cancellationToken);

    /// <summary>
    /// Streams the results of a command asynchronously.
    /// </summary>
    /// <typeparam name="T"></typeparam>
    /// <param name="transaction"></param>
    /// <param name="commandText"></param>
    /// <param name="dbParams"></param>
    /// <param name="map"></param>
    /// <param name="commandBehavior"></param>
    /// <param name="commandType"></param>
    /// <param name="commandTimeout"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public static async IAsyncEnumerable<T> StreamAsync<T>(
        this IDbTransaction transaction,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        [EnumeratorCancellation]
        CancellationToken cancellationToken = default) {
        using var command = transaction.CreateTransactionCommand();
        await foreach (var item in command.StreamAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, cancellationToken)) {
            yield return item;
        }
    }

    /// <summary>
    /// Streams the results of a command asynchronously.
    /// </summary>
    /// <typeparam name="T"></typeparam>
    /// <param name="transaction"></param>
    /// <param name="commandText"></param>
    /// <param name="map"></param>
    /// <param name="commandBehavior"></param>
    /// <param name="commandType"></param>
    /// <param name="commandTimeout"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public static async IAsyncEnumerable<T> StreamAsync<T>(
        this IDbTransaction transaction,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        [EnumeratorCancellation]
        CancellationToken cancellationToken = default) {
        using var command = transaction.CreateTransactionCommand();
        await foreach (var item in command.StreamAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, cancellationToken)) {
            yield return item;
        }
    }
}
