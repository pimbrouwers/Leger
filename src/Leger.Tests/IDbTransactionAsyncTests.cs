namespace Leger.Tests;

[Collection("TestDb")]
public class IDbTransactionTestsAsync(TestDb testDb) {
    [Fact]
    public async Task CanExecuteAsync() {
        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        await tran.ExecuteAsync("""
            INSERT INTO test_values (description) VALUES (@description);
            """, new("description", TestDb.GenerateRandomString()), cancellationToken: TestContext.Current.CancellationToken);

        tran.Commit();
        Assert.True(true);
    }

    [Fact]
    public async Task CanScalarAsync() {
        var expected = TestDb.GenerateRandomString();

        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        var result =
            await tran.ScalarAsync("SELECT @description AS description", new("description", expected), cancellationToken: TestContext.Current.CancellationToken);

        tran.Commit();
        Assert.Equal(expected, result as string);
    }

    [Fact]
    public async Task CanQueryAsync() {
        var expected = TestDb.GenerateRandomString();

        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        var result =
            await tran.QueryAsync("SELECT @description AS description", new("description", expected), TestClassReader.Map, cancellationToken: TestContext.Current.CancellationToken);

        tran.Commit();
        Assert.Equal(expected, result.First().Description);
    }

    [Fact]
    public async Task CanQuerySingleAsync() {
        var expected = TestDb.GenerateRandomString();

        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        var result =
            await tran.QuerySingleAsync("SELECT @description AS description", new("description", expected), TestClassReader.Map, cancellationToken: TestContext.Current.CancellationToken);

        tran.Commit();
        Assert.Equal(expected, result.Description);
    }

    [Fact]
    public async Task ReadShouldWorkAsync() {
        var expected = TestDb.GenerateRandomString();
        var sql = "SELECT 1 AS num1, 2 AS num2";
        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        var dt = await tran.ReadAsync(sql, rd => {
            var dt = new DataTable();
            dt.Load(rd);
            return dt;
        }, cancellationToken: TestContext.Current.CancellationToken);

        tran.Commit();
        Assert.Equal(2, dt.Columns.Count);
        Assert.Single(dt.Rows);
    }

    [Fact]
    public async Task CanExecuteTranWithCommitAsync() {
        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        var p = new DbParams("description", TestDb.GenerateRandomString());
        await tran.ExecuteAsync("""
            INSERT INTO test_values (description) VALUES (@description);
            """, p, cancellationToken: TestContext.Current.CancellationToken);

        tran.Commit();

        var exists =
            await conn.QuerySingleAsync("""
            SELECT description FROM test_values WHERE description = @description;
            """, p, TestClassReader.Map, ct: TestContext.Current.CancellationToken);

        Assert.NotNull(exists);
    }

    [Fact]
    public async Task CanExecuteTranWithRollbackAsync() {
        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        var p = new DbParams("description", TestDb.GenerateRandomString());
        await tran.ExecuteAsync("""
            INSERT INTO test_values (description) VALUES (@description);
            """, p, cancellationToken: TestContext.Current.CancellationToken);

        tran.Rollback();

        var exists =
            await conn.QuerySingleAsync("""
            SELECT description FROM test_values WHERE description = @description;
            """, p, TestClassReader.Map, ct: TestContext.Current.CancellationToken);

        Assert.Null(exists);
    }

    [Fact]
    public async Task ExecuteAsync_ShouldThrowForNullCommandText() {
        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        var exception = await Assert.ThrowsAsync<DatabaseExecutionException>(async () => {
            await tran.ExecuteAsync(null!, cancellationToken: TestContext.Current.CancellationToken);
        });

        tran.Commit();
        Assert.Equal(DatabaseErrorCode.NoCommandText, exception.ErrorCode);
    }

    [Fact]
    public async Task ExecuteAsync_ShouldThrowForInvalidCommandType() {
        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        var exception = await Assert.ThrowsAsync<DatabaseExecutionException>(async () => {
            await tran.ExecuteAsync("INVALID SQL;", commandType: (CommandType)999, cancellationToken: TestContext.Current.CancellationToken);
        });

        tran.Commit();
        Assert.Equal(DatabaseErrorCode.InvalidCommandType, exception.ErrorCode);
    }

    [Fact]
    public async Task ScalarAsync_ShouldReturnNullForEmptyResult() {
        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        var result = await tran.ScalarAsync("SELECT NULL AS value;", cancellationToken: TestContext.Current.CancellationToken);

        tran.Commit();
        Assert.Null(result);
    }

    [Fact]
    public async Task ScalarAsync_ShouldThrowForInvalidSql() {
        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        await Assert.ThrowsAsync<DatabaseExecutionException>(async () => {
            await tran.ScalarAsync("INVALID SQL;", cancellationToken: TestContext.Current.CancellationToken);
        });
    }

    [Fact]
    public async Task QueryAsync_ShouldReturnEmptyForNoResults() {
        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        var result = await tran.QueryAsync("SELECT * FROM test_values WHERE 1 = 0;", TestClassReader.Map, cancellationToken: TestContext.Current.CancellationToken);

        tran.Commit();
        Assert.Empty(result);
    }

    [Fact]
    public async Task QuerySingleAsync_ShouldNotThrowForMultipleResults() {
        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        var result = await tran.QuerySingleAsync("SELECT 1 AS n UNION SELECT 2 AS n ORDER BY 1 ASC;", rd => rd.GetInt32(0), cancellationToken: TestContext.Current.CancellationToken);

        tran.Commit();
        Assert.Equal(1, result);
    }

    [Fact]
    public async Task QuerySingleAsync_ShouldNotThrowForNoResults() {
        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        var result = await tran.QuerySingleAsync("SELECT 1 AS n WHERE 1 = 0;", rd => new { n = rd.GetInt32(0) }, cancellationToken: TestContext.Current.CancellationToken);

        tran.Commit();
        Assert.Null(result);
    }

    [Fact]
    public async Task ExecuteManyAsync_ShouldHandleEmptyParamList() {
        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        var paramList = Enumerable.Empty<DbParams>();

        await tran.ExecuteManyAsync("INSERT INTO test_values (description) VALUES (@description);", paramList, cancellationToken: TestContext.Current.CancellationToken);

        var result = await tran.QueryAsync("SELECT description FROM test_values WHERE description LIKE 'ExecuteMany_ShouldHandleEmptyParamList%';", TestClassReader.Map, cancellationToken: TestContext.Current.CancellationToken);

        tran.Commit();
        Assert.Empty(result);
    }

    [Fact]
    public async Task ReadAsync_ShouldThrowForInvalidMapping() {
        using var conn = testDb.CreateConnection();
        using var tran = conn.CreateTransaction();

        var sql = "SELECT 1 AS num1, 2 AS num2";

        await Assert.ThrowsAsync<DatabaseExecutionException>(async () => {
            await tran.ReadAsync<object>(sql, rd => {
                throw new InvalidOperationException("Simulated mapping error");
            }, cancellationToken: TestContext.Current.CancellationToken);
        });

        tran.Commit();
    }

    [Fact]
    public async Task ReadShouldWorkAsyncWithAsyncMap() {
        var expected = TestDb.GenerateRandomString();
        var sql = "SELECT 1 AS num UNION SELECT 2";
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();
        using var tran = conn.CreateTransaction();

        var result = await tran.ReadAsync(sql, rd => {
            return rd.MapAsync(r => r.GetInt32(0));
        }, cancellationToken: TestContext.Current.CancellationToken);

        tran.Commit();

        Assert.Equal(2, result.Count());
    }
}
