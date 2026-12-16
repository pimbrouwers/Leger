namespace Leger.Tests;

[Collection("TestDb")]
public class IDbConnectionFactoryTests(TestDb testDb) {
    [Fact]
    public void CanExecute() {
        testDb.Execute("""
            INSERT INTO test_values (description) VALUES (@description);
            """,
            new("description", TestDb.GenerateRandomString()));

        Assert.True(true);
    }

    [Fact]
    public void CanScalar() {
        var expected = TestDb.GenerateRandomString();

        var result =
            testDb.Scalar(
                "SELECT @description AS description",
                new("description", expected));

        Assert.Equal(expected, result as string);
    }

    [Fact]
    public void CanQuery() {
        var expected = TestDb.GenerateRandomString();

        var result =
            testDb.Query(
                "SELECT @description AS description",
                new("description", expected),
                TestClassReader.Map);

        Assert.Equal(expected, result.First().Description);
    }

    [Fact]
    public void CanQuerySingle() {
        var expected = TestDb.GenerateRandomString();

        var result =
            testDb.QuerySingle(
                "SELECT @description AS description",
                new("description", expected),
                TestClassReader.Map);

        Assert.Equal(expected, result.Description);
    }

    [Fact]
    public void ReadShouldWork() {
        var expected = TestDb.GenerateRandomString();
        var sql = "SELECT 1 AS num1, 2 AS num2";
        var dt = testDb.Read(sql, rd => {
            var dt = new DataTable();
            dt.Load(rd);
            return dt;
        });

        Assert.Equal(2, dt.Columns.Count);
        Assert.Single(dt.Rows);
    }

    [Fact]
    public void Execute_ShouldThrowForNullCommandText() {
        var exception = Assert.Throws<DatabaseExecutionException>(() => {
            testDb.Execute(null!);
        });

        Assert.Equal(DatabaseErrorCode.NoCommandText, exception.ErrorCode);
    }

    [Fact]
    public void Execute_ShouldThrowForInvalidCommandType() {
        var exception = Assert.Throws<DatabaseExecutionException>(() => {
            testDb.Execute("INVALID SQL;", commandType: (CommandType)999);
        });

        Assert.Equal(DatabaseErrorCode.InvalidCommandType, exception.ErrorCode);
    }

    [Fact]
    public void Scalar_ShouldReturnNullForEmptyResult() {
        var result = testDb.Scalar("SELECT NULL AS value;");
        Assert.Null(result);
    }

    [Fact]
    public void Scalar_ShouldThrowForInvalidSql() {
        Assert.Throws<DatabaseExecutionException>(() => {
            testDb.Scalar("INVALID SQL;");
        });
    }

    [Fact]
    public void Query_ShouldReturnEmptyForNoResults() {
        var result = testDb.Query(
            "SELECT * FROM test_values WHERE 1 = 0;",
            TestClassReader.Map);

        Assert.Empty(result);
    }

    [Fact]
    public void QuerySingle_ShouldNotThrowForMultipleResults() {
        var result = testDb.QuerySingle(
            "SELECT 1 AS n UNION SELECT 2 AS n ORDER BY 1 ASC;",
            rd => rd.GetInt32(0));

        Assert.Equal(1, result);
    }

    [Fact]
    public void QuerySingle_ShouldNotThrowForNoResults() {
        var result = testDb.QuerySingle(
            "SELECT 1 AS n WHERE 1 = 0;",
            rd => new { n = rd.GetInt32(0) });

        Assert.Null(result);
    }

    [Fact]
    public void ExecuteMany_ShouldHandleEmptyParamList() {
        var paramList = Enumerable.Empty<DbParams>();

        testDb.ExecuteMany(
            "INSERT INTO test_values (description) VALUES (@description);",
            paramList);

        var result = testDb.Query(
            "SELECT description FROM test_values WHERE description LIKE 'ExecuteMany_ShouldHandleEmptyParamList%';",
            TestClassReader.Map);

        Assert.Empty(result);
    }

    [Fact]
    public void Read_ShouldThrowForInvalidMapping() {
        var sql = "SELECT 1 AS num1, 2 AS num2";

        Assert.Throws<DatabaseExecutionException>(() => {
            testDb.Read<object>(sql, rd => {
                throw new InvalidOperationException("Simulated mapping error");
            });
        });
    }
}
