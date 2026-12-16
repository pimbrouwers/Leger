namespace Leger;
/// <summary>
/// IDbTransaction extensions.
/// </summary>
public static class IDbTransactionExtensions {
    /// <summary>
    /// Executes a command.
    /// </summary>
    public static void Execute(
        this IDbTransaction transaction,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var command = transaction.CreateTransactionCommand();
        command.Execute(commandText, dbParams, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command many times.
    /// </summary>
    public static void ExecuteMany(
        this IDbTransaction transaction,
        string commandText,
        IEnumerable<DbParams> paramList,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var command = transaction.CreateTransactionCommand();
        command.ExecuteMany(commandText, paramList, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command and returns a scalar.
    /// </summary>
    public static object? Scalar(
        this IDbTransaction transaction,
        string commandText,
        DbParams? dbParams = null,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var command = transaction.CreateTransactionCommand();
        return command.Scalar(commandText, dbParams ?? [], commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/>.
    /// </summary>
    public static IEnumerable<T> Query<T>(
        this IDbTransaction transaction,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var command = transaction.CreateTransactionCommand();
        return command.Query(commandText, dbParams, map, commandBehavior, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command and returns an enumerable of type <typeparamref name="T"/>.
    /// </summary>
    public static IEnumerable<T> Query<T>(
        this IDbTransaction transaction,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) =>
        transaction.Query(commandText, [], map, commandBehavior, commandType, commandTimeout);

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/>.
    /// </summary>
    public static T QuerySingle<T>(
        this IDbTransaction transaction,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var command = transaction.CreateTransactionCommand();
        return command.QuerySingle(commandText, dbParams, map, commandBehavior, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command and returns a single result of type <typeparamref name="T"/>.
    /// </summary>
    public static T QuerySingle<T>(
        this IDbTransaction transaction,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) =>
        transaction.QuerySingle(commandText, [], map, commandBehavior, commandType, commandTimeout);

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type <typeparamref name="T"/>.
    /// </summary>
    public static T Read<T>(
        this IDbTransaction transaction,
        string commandText,
        DbParams dbParams,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) {
        using var command = transaction.CreateTransactionCommand();
        return command.Read(commandText, dbParams, map, commandBehavior, commandType, commandTimeout);
    }

    /// <summary>
    /// Executes a command, applies the <paramref name="map"/> function to the
    /// <see cref="IDataReader"/>, and returns the result of type <typeparamref name="T"/>.
    /// </summary>
    public static T Read<T>(
        this IDbTransaction transaction,
        string commandText,
        Func<IDataReader, T> map,
        CommandBehavior commandBehavior = CommandBehavior.Default,
        CommandType commandType = CommandType.Text,
        int commandTimeout = IDbCommandExtensions.DefaultTimeout) =>
        transaction.Read(commandText, [], map, commandBehavior, commandType, commandTimeout);

    internal static IDbCommand CreateTransactionCommand(
        this IDbTransaction transaction) {
        var command =
            transaction.Connection?.CreateCommand() ??
            throw new DatabaseTransactionException();

        command.Transaction = transaction;
        return command;
    }
}
