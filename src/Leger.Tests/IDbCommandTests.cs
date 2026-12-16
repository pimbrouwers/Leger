namespace Leger.Tests;

[Collection("TestDb")]
public class IDbCommandTests(TestDb testDb) {
    [Fact]
    public void CanExecute() {
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        cmd.Execute("""
            INSERT INTO test_values (description) VALUES (@description);
            """,
            new("description", TestDb.GenerateRandomString()));

        Assert.True(true);
    }

    [Fact]
    public void CanScalar() {
        var expected = TestDb.GenerateRandomString();

        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        var result =
            conn.Scalar(
                "SELECT @description AS description",
                new("description", expected));

        Assert.Equal(expected, result as string);
    }

    [Fact]
    public void CanQuery() {
        var expected = TestDb.GenerateRandomString();

        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        var result =
            cmd.Query(
                "SELECT @description AS description",
                new("description", expected),
                TestClassReader.Map);

        Assert.Equal(expected, result.First().Description);
    }

    [Fact]
    public void CanQuerySingle() {
        var expected = TestDb.GenerateRandomString();

        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        var result =
            cmd.QuerySingle(
                "SELECT @description AS description",
                new("description", expected),
                TestClassReader.Map);

        Assert.Equal(expected, result.Description);
    }

    [Fact]
    public void ReadShouldWork() {
        var expected = TestDb.GenerateRandomString();
        var sql = "SELECT 1 AS num1, 2 AS num2";
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        var dt = cmd.Read(sql, rd => {
            var dt = new DataTable();
            dt.Load(rd);
            return dt;
        });

        Assert.Equal(2, dt.Columns.Count);
        Assert.Single(dt.Rows);
    }

    [Fact]
    public void Execute_ShouldThrowForNullCommandText() {
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        var exception = Assert.Throws<DatabaseExecutionException>(() => {
            cmd.Execute(null!);
        });

        Assert.Equal(DatabaseErrorCode.NoCommandText, exception.ErrorCode);
    }

    [Fact]
    public void Execute_ShouldThrowForInvalidCommandType() {
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        var exception = Assert.Throws<DatabaseExecutionException>(() => {
            cmd.Execute("INVALID SQL;", commandType: (CommandType)999);
        });

        Assert.Equal(DatabaseErrorCode.InvalidCommandType, exception.ErrorCode);
    }

    [Fact]
    public void Scalar_ShouldReturnNullForEmptyResult() {
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        var result = cmd.Scalar("SELECT NULL AS value;");
        Assert.Null(result);
    }

    [Fact]
    public void Scalar_ShouldThrowForInvalidSql() {
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        Assert.Throws<DatabaseExecutionException>(() => {
            cmd.Scalar("INVALID SQL;");
        });
    }

    [Fact]
    public void Query_ShouldReturnEmptyForNoResults() {
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        var result = cmd.Query(
            "SELECT * FROM test_values WHERE 1 = 0;",
            TestClassReader.Map);

        Assert.Empty(result);
    }

    [Fact]
    public void QuerySingle_ShouldNotThrowForMultipleResults() {
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        var result = cmd.QuerySingle(
            "SELECT 1 AS n UNION SELECT 2 AS n ORDER BY 1 ASC;",
            rd => rd.GetInt32(0));

        Assert.Equal(1, result);
    }

    [Fact]
    public void QuerySingle_ShouldNotThrowForNoResults() {
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        var result = cmd.QuerySingle(
            "SELECT 1 AS n WHERE 1 = 0;",
            rd => new { n = rd.GetInt32(0) });

        Assert.Null(result);
    }

    [Fact]
    public void ExecuteMany_ShouldHandleEmptyParamList() {
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        var paramList = Enumerable.Empty<DbParams>();

        cmd.ExecuteMany(
            "INSERT INTO test_values (description) VALUES (@description);",
            paramList);

        var result = cmd.Query(
            "SELECT description FROM test_values WHERE description LIKE 'ExecuteMany_ShouldHandleEmptyParamList%';",
            TestClassReader.Map);

        Assert.Empty(result);
    }

    [Fact]
    public void Read_ShouldThrowForInvalidMapping() {
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        var sql = "SELECT 1 AS num1, 2 AS num2";

        Assert.Throws<DatabaseExecutionException>(() => {
            cmd.Read<object>(sql, rd => {
                throw new InvalidOperationException("Simulated mapping error");
            });
        });
    }

    [Fact]
    public void Execute_ShouldNotThrowForClosedConnection() {
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        conn.Close();

        cmd.Execute("INSERT INTO test_values (description) VALUES ('Execute_ShouldNotThrowForClosedConnection');");

        var result = cmd.Scalar("SELECT description FROM test_values WHERE description = 'Execute_ShouldNotThrowForClosedConnection';");

        Assert.Equal("Execute_ShouldNotThrowForClosedConnection", result as string);
    }

    [Fact]
    public void Scalar_ShouldNotThrowForClosedConnection() {
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        conn.Close();

        var result = cmd.Scalar("""
            SELECT 'Scalar_ShouldNotThrowForClosedConnection' AS description;
            """);

        Assert.Equal("Scalar_ShouldNotThrowForClosedConnection", result as string);
    }

    [Fact]
    public void Query_ShouldNotThrowForClosedConnection() {
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        conn.Close();

        var result = cmd.Query(
            "SELECT 'Query_ShouldNotThrowForClosedConnection' AS description;",
            TestClassReader.Map);

        Assert.Single(result);
        Assert.Equal("Query_ShouldNotThrowForClosedConnection", result.First().Description);
    }

    [Fact]
    public void QuerySingle_ShouldNotThrowForClosedConnection() {
        using var conn = testDb.CreateConnection();
        using var cmd = conn.CreateCommand();

        conn.Close();

        var result = cmd.QuerySingle(
            "SELECT 'QuerySingle_ShouldNotThrowForClosedConnection' AS description;",
            TestClassReader.Map);

        Assert.Equal("QuerySingle_ShouldNotThrowForClosedConnection", result.Description);
    }
}
