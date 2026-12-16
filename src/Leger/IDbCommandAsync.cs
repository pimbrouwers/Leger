using System.Diagnostics.CodeAnalysis;

namespace Leger;

/// <summary>
/// Async extensions for <see cref="IDbCommand"/>.
/// </summary>
public static class IDbCommandAsyncExtensions {
    /// <summary>
    /// Executes a command asynchronously.
    /// </summary>
    public static async Task ExecuteAsync(
        this IDbCommand command,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) {
        var dbCommand = ThrowIfNotDbCommand(command);

        dbCommand.Prepare(commandText, dbParams ?? [], commandType, commandTimeout);

        await dbCommand.TryOpenConnectionAsync(cancellationToken);

        try {
            await dbCommand.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex) {
            throw new DatabaseExecutionException(DatabaseErrorCode.CouldNotExecuteNonQuery, ex);
        }
    }

    /// <summary>
    /// Executes a command many times asynchronously.
    /// </summary>
    public static async Task ExecuteManyAsync(
        this IDbCommand command,
        string commandText,
        IEnumerable<DbParams> paramList,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) {
        var dbCommand = ThrowIfNotDbCommand(command);

        dbCommand.Prepare(commandText, [], commandType, commandTimeout);

        await dbCommand.TryOpenConnectionAsync(cancellationToken);

        try {
            foreach (var param in paramList) {
                command.SetDbParams(param);
                await dbCommand.ExecuteNonQueryAsync(cancellationToken);
            }
        }
        catch (Exception ex) {
            throw new DatabaseExecutionException(DatabaseErrorCode.CouldNotExecuteNonQuery, ex);
        }
    }

    /// <summary>
    /// Executes a command and returns a scalar asynchronously.
    /// </summary>
    public static async Task<object?> ScalarAsync(
        this IDbCommand command,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) {
        var dbCommand = ThrowIfNotDbCommand(command);

        dbCommand.Prepare(commandText, dbParams ?? [], commandType, commandTimeout);

        await dbCommand.TryOpenConnectionAsync(cancellationToken);

        try {
            var result = await dbCommand.ExecuteScalarAsync(cancellationToken);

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
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<IEnumerable<T>> QueryAsync<T>(
        this IDbCommand command,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) {
        var dbCommand = ThrowIfNotDbCommand(command);

        dbCommand.Prepare(commandText, dbParams ?? [], commandType, commandTimeout);

        await dbCommand.TryOpenConnectionAsync(cancellationToken);

        using var rd = await dbCommand.TryExecuteReaderAsync(commandBehavior, cancellationToken);

        try {
            return await rd.MapAsync(map);
        }
        catch (Exception ex) {
            if (ex is DatabaseReadFieldException) {
                throw;
            }

            throw new DatabaseExecutionException(DatabaseErrorCode.CouldNotMapDataReader, ex);
        }
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static Task<IEnumerable<T>> QueryAsync<T>(
        this IDbCommand command,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) =>
        command.QueryAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, cancellationToken);

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<T> QuerySingleAsync<T>(
        this IDbCommand command,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) {
        var dbCommand = ThrowIfNotDbCommand(command);

        dbCommand.Prepare(commandText, dbParams, commandType, commandTimeout);

        await dbCommand.TryOpenConnectionAsync(cancellationToken);
        using var rd = await dbCommand.TryExecuteReaderAsync(commandBehavior, cancellationToken);

        try {
            return await rd.MapFirstAsync(map);
        }
        catch (Exception ex) {
            if (ex is DatabaseReadFieldException) {
                throw;
            }

            throw new DatabaseExecutionException(DatabaseErrorCode.CouldNotMapDataReaderFirst, ex);
        }
    }

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static Task<T> QuerySingleAsync<T>(
        this IDbCommand command,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) =>
        command.QuerySingleAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, cancellationToken);

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<T> ReadAsync<T>(
        this IDbCommand command,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) {
        var dbCommand = ThrowIfNotDbCommand(command);

        dbCommand.Prepare(commandText, dbParams, commandType, commandTimeout);

        await dbCommand.TryOpenConnectionAsync(cancellationToken);

        using var rd = await dbCommand.TryExecuteReaderAsync(commandBehavior, cancellationToken);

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
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static Task<T> ReadAsync<T>(
        this IDbCommand command,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) =>
        command.ReadAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, cancellationToken);

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async Task<T> ReadAsync<T>(
        this IDbCommand command,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, Task<T>> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) {
        var dbCommand = ThrowIfNotDbCommand(command);

        dbCommand.Prepare(commandText, dbParams, commandType, commandTimeout);

        await dbCommand.TryOpenConnectionAsync(cancellationToken);

        using var rd = await dbCommand.TryExecuteReaderAsync(commandBehavior, cancellationToken);

        try {
            return await map(rd);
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
    /// <see cref="IDataReader"/>, and returns the result of type
    /// <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static Task<T> ReadAsync<T>(
        this IDbCommand command,
        string commandText,
        Func<IDataReader, Task<T>> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) =>
        command.ReadAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, cancellationToken);

    /// <summary>
    /// Executes a command and returns an async enumerable of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static async IAsyncEnumerable<T> StreamAsync<T>(
        this IDbCommand command,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        [EnumeratorCancellation]
        CancellationToken cancellationToken = default) {
        var dbCommand = ThrowIfNotDbCommand(command);

        dbCommand.Prepare(commandText, dbParams, commandType, commandTimeout);

        await dbCommand.TryOpenConnectionAsync(cancellationToken);

        var rd = await dbCommand.TryExecuteReaderAsync(commandBehavior, cancellationToken);

        try {
            await foreach (var item in rd.MapStreamAsync(map, cancellationToken)) {
                yield return item;
            }
        }
        finally {
            // Ensure the reader is disposed after enumeration
            await rd.DisposeAsync();
        }
    }

    /// <summary>
    /// Executes a command and returns an async enumerable of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public static IAsyncEnumerable<T> StreamAsync<T>(
        this IDbCommand command,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken cancellationToken = default) =>
        command.StreamAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, cancellationToken);

    internal static async Task<DbDataReader> TryExecuteReaderAsync(
        this DbCommand command,
        CommandBehavior commandBehavior,
        CancellationToken cancellationToken = default) {
        await command.TryOpenConnectionAsync();

        try {
            return await command.ExecuteReaderAsync(commandBehavior, cancellationToken);
        }
        catch (Exception ex) {
            if (ex is DatabaseReadFieldException) {
                throw;
            }

            throw new DatabaseExecutionException(DatabaseErrorCode.CouldNotExecuteReader, ex);
        }
    }

    private static async Task TryOpenConnectionAsync(this DbCommand command, CancellationToken cancellationToken = default) {
        if (command.Connection is DbConnection connection) {
            await connection.TryOpenAsync(cancellationToken);
        }
        else {
            throw new NotSupportedException($"{command.Connection.GetType().Name} must derive from {nameof(DbConnection)} to support asynchronous execution.");
        }
    }

    private static DbCommand ThrowIfNotDbCommand(IDbCommand command) {
        if (command is not DbCommand dbCommand) {
            throw new NotSupportedException($"{command.GetType().Name} must derive from {nameof(DbCommand)} to support asynchronous execution.");
        }
        return dbCommand;
    }
}
