namespace Leger.Tests;

[Collection("TestDb")]
public class IDbConnectionTestsAsync(TestDb testDb) {
    [Fact]
    public async Task CanExecuteAsync() {
        using var conn = testDb.CreateConnection();

        await conn.ExecuteAsync("""
            INSERT INTO test_values (description) VALUES (@description);
            """, new("description", TestDb.GenerateRandomString()), ct: TestContext.Current.CancellationToken);

        Assert.True(true);
    }

    [Fact]
    public async Task CanScalarAsync() {
        var expected = TestDb.GenerateRandomString();

        using var conn = testDb.CreateConnection();

        var result =
            await conn.ScalarAsync("SELECT @description AS description", new("description", expected), ct: TestContext.Current.CancellationToken);

        Assert.Equal(expected, result as string);
    }

    [Fact]
    public async Task CanQueryAsync() {
        var expected = TestDb.GenerateRandomString();

        using var conn = testDb.CreateConnection();

        var result =
            await conn.QueryAsync("SELECT @description AS description", new("description", expected), TestClassReader.Map, ct: TestContext.Current.CancellationToken);

        Assert.Equal(expected, result.First().Description);
    }

    [Fact]
    public async Task CanQuerySingleAsync() {
        var expected = TestDb.GenerateRandomString();

        using var conn = testDb.CreateConnection();

        var result =
            await conn.QuerySingleAsync("SELECT @description AS description", new("description", expected), TestClassReader.Map, ct: TestContext.Current.CancellationToken);

        Assert.Equal(expected, result.Description);
    }

    [Fact]
    public async Task ReadShouldWorkAsync() {
        var expected = TestDb.GenerateRandomString();
        var sql = "SELECT 1 AS num1, 2 AS num2";
        using var conn = testDb.CreateConnection();
        var dt = await conn.ReadAsync(sql, rd => {
            var dt = new DataTable();
            dt.Load(rd);
            return dt;
        }, ct: TestContext.Current.CancellationToken);

        Assert.Equal(2, dt.Columns.Count);
        Assert.Single(dt.Rows);
    }

    [Fact]
    public async Task ExecuteAsync_ShouldThrowForNullCommandText() {
        using var conn = testDb.CreateConnection();

        var exception = await Assert.ThrowsAsync<DatabaseExecutionException>(async () => {
            await conn.ExecuteAsync(null!, ct: TestContext.Current.CancellationToken);
        });

        Assert.Equal(DatabaseErrorCode.NoCommandText, exception.ErrorCode);
    }

    [Fact]
    public async Task ExecuteAsync_ShouldThrowForInvalidCommandType() {
        using var conn = testDb.CreateConnection();

        var exception = await Assert.ThrowsAsync<DatabaseExecutionException>(async () => {
            await conn.ExecuteAsync("INVALID SQL;", commandType: (CommandType)999, ct: TestContext.Current.CancellationToken);
        });

        Assert.Equal(DatabaseErrorCode.InvalidCommandType, exception.ErrorCode);
    }

    [Fact]
    public async Task ScalarAsync_ShouldReturnNullForEmptyResult() {
        using var conn = testDb.CreateConnection();

        var result = await conn.ScalarAsync("SELECT NULL AS value;", ct: TestContext.Current.CancellationToken);
        Assert.Null(result);
    }

    [Fact]
    public async Task ScalarAsync_ShouldThrowForInvalidSql() {
        using var conn = testDb.CreateConnection();

        await Assert.ThrowsAsync<DatabaseExecutionException>(async () => {
            await conn.ScalarAsync("INVALID SQL;", ct: TestContext.Current.CancellationToken);
        });
    }

    [Fact]
    public async Task QueryAsync_ShouldReturnEmptyForNoResults() {
        using var conn = testDb.CreateConnection();

        var result = await conn.QueryAsync("SELECT * FROM test_values WHERE 1 = 0;", TestClassReader.Map, ct: TestContext.Current.CancellationToken);

        Assert.Empty(result);
    }

    [Fact]
    public async Task QuerySingleAsync_ShouldNotThrowForMultipleResults() {
        using var conn = testDb.CreateConnection();

        var result = await conn.QuerySingleAsync("SELECT 1 AS n UNION SELECT 2 AS n ORDER BY 1 ASC;", rd => rd.GetInt32(0), ct: TestContext.Current.CancellationToken);

        Assert.Equal(1, result);
    }

    [Fact]
    public async Task QuerySingleAsync_ShouldNotThrowForNoResults() {
        using var conn = testDb.CreateConnection();

        var result = await conn.QuerySingleAsync("SELECT 1 AS n WHERE 1 = 0;", rd => new { n = rd.GetInt32(0) }, ct: TestContext.Current.CancellationToken);

        Assert.Null(result);
    }

    [Fact]
    public async Task ExecuteManyAsync_ShouldHandleEmptyParamList() {
        using var conn = testDb.CreateConnection();

        var paramList = Enumerable.Empty<DbParams>();

        await conn.ExecuteManyAsync("INSERT INTO test_values (description) VALUES (@description);", paramList, ct: TestContext.Current.CancellationToken);

        var result = await conn.QueryAsync("SELECT description FROM test_values WHERE description LIKE 'ExecuteMany_ShouldHandleEmptyParamList%';", TestClassReader.Map, ct: TestContext.Current.CancellationToken);

        Assert.Empty(result);
    }

    [Fact]
    public async Task ReadAsync_ShouldThrowForInvalidMapping() {
        using var conn = testDb.CreateConnection();

        var sql = "SELECT 1 AS num1, 2 AS num2";

        await Assert.ThrowsAsync<DatabaseExecutionException>(async () => {
            await conn.ReadAsync<object>(sql, rd => {
                throw new InvalidOperationException("Simulated mapping error");
            }, ct: TestContext.Current.CancellationToken);
        });
    }

    [Fact]
    public async Task ReadShouldWorkAsyncWithAsyncMap() {
        var expected = TestDb.GenerateRandomString();
        var sql = "SELECT 1 AS num UNION SELECT 2";
        using var conn = testDb.CreateConnection();

        var result = await conn.ReadAsync(sql, rd => {
            return rd.MapAsync(r => r.GetInt32(0));
        }, ct: TestContext.Current.CancellationToken);

        Assert.Equal(2, result.Count());
    }
}
