using System.Diagnostics.CodeAnalysis;

namespace Leger;

/// <summary>
/// Represents a database connection and its current state
/// </summary>
/// <param name="connectionFactory">The database connection factory</param>
public sealed class DbContext(IDbConnectionFactory connectionFactory) : IDisposable, IAsyncDisposable {
    private readonly IDbConnectionFactory _connectionFactory = connectionFactory;
    private IDbConnection? _connection;
    private IDbTransaction? _transaction;

    /// <summary>
    /// Current state of the context
    /// </summary>
    public DbContextState State { get; private set; } = DbContextState.Closed;

    /// <summary>
    /// Begin a new unit of work
    /// </summary>
    public void Begin() {
        if (_transaction is not null) {
            ThrowTransactionFailure(nameof(Begin), new InvalidOperationException("A transaction is already in progress"));
        }

        Prepare();
        if (_connection is null) {
            ThrowConnectionNotInitialized(nameof(Begin));
        }

        try {
            _connection.TryOpen();
            _transaction = _connection.BeginTransaction();
            State = DbContextState.Open;
        }
        catch (Exception ex) {
            State = DbContextState.Ready;
            Reset();
            Close();
            ThrowTransactionNotInitialized(nameof(Begin), ex);
        }
    }

    /// <summary>
    /// Commit the current unit of work
    /// Reset the database connection, transaction, and unit of work
    /// </summary>
    public void Commit() {
        if (_transaction is null || State != DbContextState.Open) {
            ThrowTransactionFailure(nameof(Commit),
                new InvalidOperationException("There is no active transaction to commit"));
        }

        try {
            _transaction.Commit();
            State = DbContextState.Committed;
        }
        catch (Exception ex) {
            try {
                _transaction.Rollback();
                State = DbContextState.RolledBack;
            }
            catch (Exception rollbackEx) {
                State = DbContextState.Failed;
                ThrowTransactionFailure(nameof(Commit), new AggregateException("Commit and rollback failed", ex, rollbackEx));
            }
            ThrowTransactionFailure(nameof(Commit), ex);
        }
        finally {
            Reset();
        }
    }

    /// <summary>
    /// Roll back the current unit of work
    /// Reset the database connection, transaction, and unit of work
    /// </summary>
    public void Rollback() {
        if (_transaction is null || (State != DbContextState.Open && State != DbContextState.Failed)) {
            ThrowTransactionNotInitialized(nameof(Rollback),
                new InvalidOperationException("There is no available transaction to rollback"));
        }

        try {
            _transaction.Rollback();
            State = DbContextState.RolledBack;
        }
        catch (Exception ex) {
            State = DbContextState.Failed;
            ThrowTransactionFailure(nameof(Rollback), ex);
        }
        finally {
            Reset();
        }
    }

    /// <summary>
    /// Begin a new unit of work
    /// </summary>
    public async Task BeginAsync(CancellationToken ct = default) {
        if (_transaction is not null) {
            ThrowTransactionFailure(nameof(BeginAsync),
                new InvalidOperationException("A transaction is already in progress"));
        }

        Prepare();

        if (_connection is null) {
            ThrowConnectionNotInitialized(nameof(BeginAsync));
        }

        if (_connection is DbConnection db) {
            try {
                await db.TryOpenAsync(ct);
                _transaction = await db.BeginTransactionAsync(ct);
                State = DbContextState.Open;
            }
            catch (Exception ex) {
                State = DbContextState.Ready;
                await ResetAsync();
                await CloseAsync();
                ThrowTransactionNotInitialized(nameof(BeginAsync), ex);
            }
        }
        else {
            ThrowTransactionFailure(nameof(BeginAsync),
                new InvalidOperationException("IDbConnection does not support BeginTransactionAsync(), please use DbContext.Begin()"));
        }
    }

    /// <summary>
    /// Commit the transaction asynchronously
    /// Roll back the transaction when commit fails
    /// </summary>
    public async Task CommitAsync(CancellationToken ct = default) {
        if (_transaction is null || State != DbContextState.Open) {
            ThrowTransactionFailure(nameof(CommitAsync),
                new InvalidOperationException("There is no active transaction to commit"));
        }

        if (_transaction is DbTransaction tx) {
            try {
                await tx.CommitAsync(ct);
                State = DbContextState.Committed;
                return;
            }
            catch (Exception ex) {
                try {
                    await RollbackAsync(ct);
                    State = DbContextState.RolledBack;
                }
                catch (Exception rollbackEx) {
                    State = DbContextState.Failed;
                    ThrowTransactionFailure(nameof(CommitAsync), new AggregateException("CommitAsync and RollbackAsync failed", ex, rollbackEx));
                }
                ThrowTransactionFailure(nameof(CommitAsync), ex);
            }
            finally {
                await ResetAsync();
            }
        }
        else {
            ThrowTransactionFailure(nameof(CommitAsync),
                new InvalidOperationException("IDbTransaction does not support CommitAsync(), please use DbContext.Commit()"));
        }
    }

    /// <summary>
    /// Roll back the transaction asynchronously
    /// Fall back to synchronous Rollback if async not available
    /// </summary>
    public async Task RollbackAsync(CancellationToken ct = default) {
        if (_transaction is null || (State != DbContextState.Open && State != DbContextState.Failed)) {
            ThrowTransactionNotInitialized(nameof(RollbackAsync),
                new InvalidOperationException("There is no active transaction to rollback"));
        }

        if (_transaction is DbTransaction tx) {
            try {
                await tx.RollbackAsync(ct);
                State = DbContextState.RolledBack;
            }
            catch (Exception ex) {
                State = DbContextState.Failed;
                ThrowTransactionFailure(nameof(RollbackAsync), ex);
            }
            finally {
                await ResetAsync();
            }
        }
        else {
            ThrowTransactionFailure(nameof(RollbackAsync),
                new InvalidOperationException("IDbTransaction does not support RollbackAsync(), please use DbContext.Rollback()"));
        }
    }

    /// <summary>
    /// Commit and dispose the current unit of work
    /// </summary>
    public void Dispose() {
        if (_transaction is not null) {
            if (State == DbContextState.Open) {
                Commit();
            }
            else {
                Rollback();
            }
        }

        Reset();
        Close();
    }

    /// <summary>
    /// Commit and dispose the current unit of work
    /// </summary>
    public async ValueTask DisposeAsync() {
        if (_transaction is not null) {
            if (State == DbContextState.Open) {
                await CommitAsync();
            }
            else {
                await RollbackAsync();
            }
        }

        await ResetAsync();
        await CloseAsync();
    }


    /// <summary>
    /// Executes a command.
    /// </summary>
    public void Execute(
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        ThrowIfFailed(nameof(Execute));
        Prepare();

        try {
            if (_transaction is not null) {
                _transaction.Execute(commandText, dbParams, commandType, commandTimeout);
            }
            else if (_connection is not null) {
                _connection.Execute(commandText, dbParams, commandType, commandTimeout);
            }
            else {
                ThrowConnectionNotInitialized(nameof(Execute));
            }
        }
        catch {
            State = DbContextState.Failed;
            throw;
        }
    }

    /// <summary>
    /// Executes a command many times.
    /// </summary>
    public void ExecuteMany(
        string commandText,
        IEnumerable<DbParams> dbParams,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        ThrowIfFailed(nameof(Execute));
        Prepare();

        try {
            if (_transaction is not null) {
                _transaction.ExecuteMany(commandText, dbParams, commandType, commandTimeout);
            }
            else if (_connection is not null) {
                _connection.ExecuteMany(commandText, dbParams, commandType, commandTimeout);
            }
            else {
                ThrowConnectionNotInitialized(nameof(Execute));
            }
        }
        catch {
            State = DbContextState.Failed;
            throw;
        }
    }

    /// <summary>
    /// Executes a command and returns a scalar.
    /// </summary>
    public object? Scalar(
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        ThrowIfFailed(nameof(Scalar));
        Prepare();

        try {
            if (_transaction is not null) {
                return _transaction.Scalar(commandText, dbParams, commandType, commandTimeout);
            }
            else if (_connection is not null) {
                return _connection.Scalar(commandText, dbParams, commandType, commandTimeout);
            }
            else {
                ThrowConnectionNotInitialized(nameof(Scalar));
                return default;
            }
        }
        catch {
            State = DbContextState.Failed;
            throw;
        }
    }


    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/>.
    /// </summary>
    public IEnumerable<T> Query<T>(
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        ThrowIfFailed(nameof(Query));
        Prepare();

        try {
            if (_transaction is not null) {
                return _transaction.Query(commandText, dbParams, map, commandBehavior, commandType, commandTimeout);
            }
            else if (_connection is not null) {
                return _connection.Query(commandText, dbParams, map, commandBehavior, commandType, commandTimeout);
            }
            else {
                ThrowConnectionNotInitialized(nameof(Query));
                return default;
            }
        }
        catch {
            State = DbContextState.Failed;
            throw;
        }
    }

    /// <summary>
    /// Executes a command with no parameters and returns an enumerable of type <typeparamref name="T"/>.
    /// </summary>
    public IEnumerable<T> Query<T>(
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) =>
        Query(commandText, [], map, commandBehavior, commandType, commandTimeout);

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/>.
    /// </summary>
    public T QuerySingle<T>(
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        ThrowIfFailed(nameof(QuerySingle));
        Prepare();

        try {
            if (_transaction is not null) {
                return _transaction.QuerySingle(commandText, dbParams, map, commandBehavior, commandType, commandTimeout);
            }
            else if (_connection is not null) {
                return _connection.QuerySingle(commandText, dbParams, map, commandBehavior, commandType, commandTimeout);
            }
            else {
                ThrowConnectionNotInitialized(nameof(QuerySingle));
                return default;
            }
        }
        catch {
            State = DbContextState.Failed;
            throw;
        }
    }
    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/>.
    /// </summary>
    public T QuerySingle<T>(
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) =>
        QuerySingle(commandText, [], map, commandBehavior, commandType, commandTimeout);

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type <typeparamref name="T"/>.
    /// </summary>
    public T Read<T>(
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        ThrowIfFailed(nameof(Read));
        Prepare();

        try {
            if (_transaction is not null) {
                return _transaction.Read(commandText, dbParams, map, commandBehavior, commandType, commandTimeout);
            }
            else if (_connection is not null) {
                return _connection.Read(commandText, dbParams, map, commandBehavior, commandType, commandTimeout);
            }
            else {
                ThrowConnectionNotInitialized(nameof(Read));
                return default;
            }
        }
        catch {
            State = DbContextState.Failed;
            throw;
        }
    }

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type <typeparamref name="T"/>.
    /// </summary>
    public T Read<T>(
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) =>
        Read(commandText, [], map, commandBehavior, commandType, commandTimeout);

    /// <summary>
    /// Executes a command asynchronously.
    /// </summary>
    public async Task ExecuteAsync(
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        ThrowIfFailed(nameof(ExecuteAsync));
        Prepare();

        try {
            if (_transaction is not null) {
                await _transaction.ExecuteAsync(commandText, dbParams, commandType, commandTimeout, ct);
            }
            else if (_connection is not null) {
                await _connection.ExecuteAsync(commandText, dbParams, commandType, commandTimeout, ct);
            }
            else {
                ThrowConnectionNotInitialized(nameof(ExecuteAsync));
            }
        }
        catch {
            State = DbContextState.Failed;
            throw;
        }
    }

    /// <summary>
    /// Executes a command many times asynchronously.
    /// </summary>
    public async Task ExecuteManyAsync(
        string commandText,
        IEnumerable<DbParams> dbParams,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        ThrowIfFailed(nameof(ExecuteManyAsync));
        Prepare();

        try {
            if (_transaction is not null) {
                await _transaction.ExecuteManyAsync(commandText, dbParams, commandType, commandTimeout, ct);
            }
            else if (_connection is not null) {
                await _connection.ExecuteManyAsync(commandText, dbParams, commandType, commandTimeout, ct);
            }
            else {
                ThrowConnectionNotInitialized(nameof(ExecuteManyAsync));
            }
        }
        catch {
            State = DbContextState.Failed;
            throw;
        }
    }

    /// <summary>
    /// Executes a command and returns a scalar asynchronously.
    /// </summary>
    public async Task<object?> ScalarAsync(
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        ThrowIfFailed(nameof(ScalarAsync));
        Prepare();

        try {
            if (_transaction is not null) {
                return await _transaction.ScalarAsync(commandText, dbParams, commandType, commandTimeout, ct);
            }
            else if (_connection is not null) {
                return await _connection.ScalarAsync(commandText, dbParams, commandType, commandTimeout, ct);
            }
            else {
                ThrowConnectionNotInitialized(nameof(ScalarAsync));
                return default;
            }
        }
        catch {
            State = DbContextState.Failed;
            throw;
        }
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public async Task<IEnumerable<T>> QueryAsync<T>(
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        ThrowIfFailed(nameof(QueryAsync));
        Prepare();

        try {
            if (_transaction is not null) {
                return await _transaction.QueryAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
            }
            else if (_connection is not null) {
                return await _connection.QueryAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
            }
            else {
                ThrowConnectionNotInitialized(nameof(QueryAsync));
                return default;
            }
        }
        catch {
            State = DbContextState.Failed;
            throw;
        }
    }

    /// <summary>
    /// Executes a command with no parameters and returns an enumerable of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public Task<IEnumerable<T>> QueryAsync<T>(
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) =>
        QueryAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, ct);

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public async Task<T> QuerySingleAsync<T>(
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        ThrowIfFailed(nameof(QuerySingleAsync));
        Prepare();

        try {
            if (_transaction is not null) {
                return await _transaction.QuerySingleAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
            }
            else if (_connection is not null) {
                return await _connection.QuerySingleAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
            }
            else {
                ThrowConnectionNotInitialized(nameof(QuerySingleAsync));
                return default;
            }
        }
        catch {
            State = DbContextState.Failed;
            throw;
        }
    }

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public Task<T> QuerySingleAsync<T>(
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) =>
        QuerySingleAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, ct);

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public async Task<T> ReadAsync<T>(
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        ThrowIfFailed(nameof(ReadAsync));
        Prepare();

        try {
            if (_transaction is not null) {
                return await _transaction.ReadAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
            }
            else if (_connection is not null) {
                return await _connection.ReadAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
            }
            else {
                ThrowConnectionNotInitialized(nameof(ReadAsync));
                return default;
            }
        }
        catch {
            State = DbContextState.Failed;
            throw;
        }
    }

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public Task<T> ReadAsync<T>(
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) =>
        ReadAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, ct);

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public async Task<T> ReadAsync<T>(
        string commandText,
        DbParams dbParams,
        Func<IDataReader, Task<T>> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        ThrowIfFailed(nameof(ReadAsync));
        Prepare();

        try {
            if (_transaction is not null) {
                return await _transaction.ReadAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
            }
            else if (_connection is not null) {
                return await _connection.ReadAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
            }
            else {
                ThrowConnectionNotInitialized(nameof(ReadAsync));
                return default;
            }
        }
        catch {
            State = DbContextState.Failed;
            throw;
        }
    }

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type <typeparamref name="T"/> asynchronously.
    /// </summary>
    public Task<T> ReadAsync<T>(
        string commandText,
        Func<IDataReader, Task<T>> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) =>
        ReadAsync(commandText, [], map, commandBehavior, commandType, commandTimeout, ct);

    /// <summary>
    /// Streams the results of a command asynchronously.
    /// </summary>
    /// <typeparam name="T"></typeparam>
    /// <param name="commandText"></param>
    /// <param name="dbParams"></param>
    /// <param name="map"></param>
    /// <param name="commandBehavior"></param>
    /// <param name="commandType"></param>
    /// <param name="commandTimeout"></param>
    /// <param name="ct"></param>
    /// <returns></returns>
    public IAsyncEnumerable<T> StreamAsync<T>(
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout,
        CancellationToken ct = default) {
        ThrowIfFailed(nameof(StreamAsync));
        Prepare();

        try {
            if (_transaction is not null) {
                return _transaction.StreamAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
            }
            else if (_connection is not null) {
                return _connection.StreamAsync(commandText, dbParams, map, commandBehavior, commandType, commandTimeout, ct);
            }
            else {
                ThrowConnectionNotInitialized(nameof(StreamAsync));
                return default;
            }
        }
        catch {
            State = DbContextState.Failed;
            throw;
        }
    }

    private void Prepare() {
        if (_connection is null) {
            _connection = _connectionFactory.CreateConnection();
            State = DbContextState.Ready;
        }
    }

    private void Reset() {
        var transaction = _transaction;
        _transaction = null;
        transaction?.Dispose();
    }

    private async Task ResetAsync() {
        var transaction = _transaction;
        _transaction = null;

        if (transaction is DbTransaction dbTransaction) {
            await dbTransaction.DisposeAsync();
        }
        else {
            transaction?.Dispose();
        }
    }

    private void Close() {
        var connection = _connection;
        _connection = null;
        connection?.Close();
        connection?.Dispose();
        State = DbContextState.Closed;
    }

    private async Task CloseAsync() {
        var connection = _connection;
        _connection = null;

        if (connection is DbConnection dbConnection) {
            await dbConnection.CloseAsync();
            await dbConnection.DisposeAsync();
        }
        else {
            connection?.Close();
            connection?.Dispose();
        }

        State = DbContextState.Closed;
    }

    private void ThrowIfFailed(string action) {
        if (State == DbContextState.Failed) {
            ThrowOperationFailure(action,
                new InvalidOperationException("The context has failed and must be rolled back or disposed."));
        }
    }

    [DoesNotReturn]
    private void ThrowConnectionNotInitialized(string action, Exception? exception = null) {
        throw new DatabaseConnectionException($"Failed to {action}, connection not initialized", exception);
    }

    [DoesNotReturn]
    private void ThrowTransactionNotInitialized(string action, Exception? exception = null) {
        throw new DatabaseTransactionException($"Failed to {action}, transaction not initialized", exception);
    }

    [DoesNotReturn]
    private void ThrowTransactionFailure(string action, Exception? exception) {
        throw new DatabaseTransactionException($"{action} experienced unexpected failure", exception);
    }

    [DoesNotReturn]
    private void ThrowOperationFailure(string action, Exception? exception) {
        throw new InvalidOperationException($"{action} experienced unexpected failure", exception);
    }
}

/// <summary>
/// Represents the current state of a database context
/// </summary>
public enum DbContextState {
    /// <summary>
    /// The database connection is closed
    /// </summary>
    Closed,

    /// <summary>
    /// The database connection is open
    /// </summary>
    Ready,

    /// <summary>
    /// The database has opened a unit of work
    /// </summary>
    Open,

    /// <summary>
    /// The current unit of work has been committed
    /// </summary>
    Committed,

    /// <summary>
    /// The current unit of work has been rolled back
    /// </summary>
    RolledBack,

    /// <summary>
    /// The current unit of work has failed unexpectedly
    /// </summary>
    Failed
}
