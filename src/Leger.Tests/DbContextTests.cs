namespace Leger.Tests;

[Collection("TestDb")]
public class DbContextTests(TestDb testDb) {
    [Fact]
    public void CanExecute() {
        var expected = TestDb.GenerateRandomString();
        using var context = new DbContext(testDb);

        context.Execute(
            "INSERT INTO test_values (description) VALUES (@description);",
            new("description", expected));

        var result = context.Scalar(
            "SELECT description FROM test_values WHERE description = @description;",
            new("description", expected));

        Assert.Equal(expected, result as string);
    }

    [Fact]
    public void CanExecuteMany() {
        var first = TestDb.GenerateRandomString();
        var second = TestDb.GenerateRandomString();
        using var context = new DbContext(testDb);

        context.ExecuteMany(
            "INSERT INTO test_values (description) VALUES (@description);",
            [
                new("description", first),
                new("description", second)
            ]);

        var result = context.Query(
            "SELECT description FROM test_values WHERE description IN (@first, @second);",
            new DbParams { ["first"] = first, ["second"] = second },
            rd => rd.ReadString("description"));

        Assert.Equal(2, result.Count());
        Assert.Contains(first, result);
        Assert.Contains(second, result);
    }

    [Fact]
    public void CanScalar() {
        var expected = TestDb.GenerateRandomString();
        using var context = new DbContext(testDb);

        var result = context.Scalar(
            "SELECT @description AS description;",
            new("description", expected));

        Assert.Equal(expected, result as string);
    }

    [Fact]
    public void CanQueryWithAndWithoutParameters() {
        var expected = TestDb.GenerateRandomString();
        using var context = new DbContext(testDb);

        var withParameters = context.Query(
            "SELECT @description AS description;",
            new("description", expected),
            TestClassReader.Map);
        var withoutParameters = context.Query(
            $"SELECT '{expected}' AS description;",
            TestClassReader.Map);

        Assert.Equal(expected, withParameters.Single().Description);
        Assert.Equal(expected, withoutParameters.Single().Description);
    }

    [Fact]
    public void CanQuerySingleWithAndWithoutParameters() {
        var expected = TestDb.GenerateRandomString();
        using var context = new DbContext(testDb);

        var withParameters = context.QuerySingle(
            "SELECT @description AS description;",
            new("description", expected),
            TestClassReader.Map);
        var withoutParameters = context.QuerySingle(
            $"SELECT '{expected}' AS description;",
            TestClassReader.Map);

        Assert.Equal(expected, withParameters.Description);
        Assert.Equal(expected, withoutParameters.Description);
    }

    [Fact]
    public void CanReadWithAndWithoutParameters() {
        using var context = new DbContext(testDb);

        var withParameters = context.Read(
            "SELECT @value AS value;",
            new("value", 1),
            rd => {
                rd.Read();
                return rd.GetInt32(0);
            });
        var withoutParameters = context.Read(
            "SELECT 2 AS value;",
            rd => {
                rd.Read();
                return rd.GetInt32(0);
            });

        Assert.Equal(1, withParameters);
        Assert.Equal(2, withoutParameters);
    }

    [Fact]
    public void CommitCompletesTransaction() {
        var expected = TestDb.GenerateRandomString();
        using var context = new DbContext(testDb);

        context.Begin();
        context.Execute(
            "INSERT INTO test_values (description) VALUES (@description);",
            new("description", expected));
        context.Commit();

        using var verification = new DbContext(testDb);
        var result = verification.Scalar(
            "SELECT description FROM test_values WHERE description = @description;",
            new("description", expected));

        Assert.Equal(DbContextState.Committed, context.State);
        Assert.Equal(expected, result as string);
    }

    [Fact]
    public void RollbackDiscardsTransaction() {
        var expected = TestDb.GenerateRandomString();
        using var context = new DbContext(testDb);

        context.Begin();
        context.Execute(
            "INSERT INTO test_values (description) VALUES (@description);",
            new("description", expected));
        context.Rollback();

        using var verification = new DbContext(testDb);
        var result = verification.Query(
            "SELECT description FROM test_values WHERE description = @description;",
            new("description", expected),
            TestClassReader.Map);

        Assert.Equal(DbContextState.RolledBack, context.State);
        Assert.Empty(result);
    }

    [Fact]
    public void FailedOperationMarksContextAsFailed() {
        using var context = new DbContext(testDb);

        Assert.Throws<DatabaseExecutionException>(() => context.Execute("INVALID SQL;"));

        Assert.Equal(DbContextState.Failed, context.State);
        Assert.Throws<InvalidOperationException>(() => context.Scalar("SELECT 1;"));
    }

    [Fact]
    public void DisposeClosesContext() {
        var context = new DbContext(testDb);

        context.Execute("SELECT 1;");
        context.Dispose();

        Assert.Equal(DbContextState.Closed, context.State);
    }

    [Fact]
    public async Task CanExecuteAsync() {
        var expected = TestDb.GenerateRandomString();
        await using var context = new DbContext(testDb);

        await context.ExecuteAsync(
            "INSERT INTO test_values (description) VALUES (@description);",
            new("description", expected),
            ct: TestContext.Current.CancellationToken);

        var result = await context.ScalarAsync(
            "SELECT description FROM test_values WHERE description = @description;",
            new("description", expected),
            ct: TestContext.Current.CancellationToken);

        Assert.Equal(expected, result as string);
    }

    [Fact]
    public async Task CanExecuteManyAsync() {
        var first = TestDb.GenerateRandomString();
        var second = TestDb.GenerateRandomString();
        await using var context = new DbContext(testDb);

        await context.ExecuteManyAsync(
            "INSERT INTO test_values (description) VALUES (@description);",
            [
                new("description", first),
                new("description", second)
            ],
            ct: TestContext.Current.CancellationToken);

        var result = await context.QueryAsync(
            "SELECT description FROM test_values WHERE description IN (@first, @second);",
            new DbParams { ["first"] = first, ["second"] = second },
            rd => rd.ReadString("description"),
            ct: TestContext.Current.CancellationToken);

        Assert.Equal(2, result.Count());
        Assert.Contains(first, result);
        Assert.Contains(second, result);
    }

    [Fact]
    public async Task CanQueryAsyncWithAndWithoutParameters() {
        var expected = TestDb.GenerateRandomString();
        await using var context = new DbContext(testDb);

        var withParameters = await context.QueryAsync(
            "SELECT @description AS description;",
            new("description", expected),
            TestClassReader.Map,
            ct: TestContext.Current.CancellationToken);
        var withoutParameters = await context.QueryAsync(
            $"SELECT '{expected}' AS description;",
            TestClassReader.Map,
            ct: TestContext.Current.CancellationToken);

        Assert.Equal(expected, withParameters.Single().Description);
        Assert.Equal(expected, withoutParameters.Single().Description);
    }

    [Fact]
    public async Task CanQuerySingleAsyncWithAndWithoutParameters() {
        var expected = TestDb.GenerateRandomString();
        await using var context = new DbContext(testDb);

        var withParameters = await context.QuerySingleAsync(
            "SELECT @description AS description;",
            new("description", expected),
            TestClassReader.Map,
            ct: TestContext.Current.CancellationToken);
        var withoutParameters = await context.QuerySingleAsync(
            $"SELECT '{expected}' AS description;",
            TestClassReader.Map,
            ct: TestContext.Current.CancellationToken);

        Assert.Equal(expected, withParameters.Description);
        Assert.Equal(expected, withoutParameters.Description);
    }

    [Fact]
    public async Task CanReadAsyncWithSynchronousAndAsynchronousMaps() {
        await using var context = new DbContext(testDb);

        var synchronousResult = await context.ReadAsync(
            "SELECT 1 AS value;",
            rd => {
                rd.Read();
                return rd.GetInt32(0);
            },
            ct: TestContext.Current.CancellationToken);
        var asynchronousResult = await context.ReadAsync(
            "SELECT 2 AS value;",
            rd => rd.MapAsync(r => r.GetInt32(0)),
            ct: TestContext.Current.CancellationToken);

        Assert.Equal(1, synchronousResult);
        Assert.Equal(2, asynchronousResult.Single());
    }

    [Fact]
    public async Task CommitAsyncCompletesTransaction() {
        var expected = TestDb.GenerateRandomString();
        await using var context = new DbContext(testDb);

        await context.BeginAsync(TestContext.Current.CancellationToken);
        await context.ExecuteAsync(
            "INSERT INTO test_values (description) VALUES (@description);",
            new("description", expected),
            ct: TestContext.Current.CancellationToken);
        await context.CommitAsync(TestContext.Current.CancellationToken);

        await using var verification = new DbContext(testDb);
        var result = await verification.ScalarAsync(
            "SELECT description FROM test_values WHERE description = @description;",
            new("description", expected),
            ct: TestContext.Current.CancellationToken);

        Assert.Equal(DbContextState.Committed, context.State);
        Assert.Equal(expected, result as string);
    }

    [Fact]
    public async Task RollbackAsyncDiscardsTransaction() {
        var expected = TestDb.GenerateRandomString();
        await using var context = new DbContext(testDb);

        await context.BeginAsync(TestContext.Current.CancellationToken);
        await context.ExecuteAsync(
            "INSERT INTO test_values (description) VALUES (@description);",
            new("description", expected),
            ct: TestContext.Current.CancellationToken);
        await context.RollbackAsync(TestContext.Current.CancellationToken);

        await using var verification = new DbContext(testDb);
        var result = await verification.QueryAsync(
            "SELECT description FROM test_values WHERE description = @description;",
            new("description", expected),
            TestClassReader.Map,
            ct: TestContext.Current.CancellationToken);

        Assert.Equal(DbContextState.RolledBack, context.State);
        Assert.Empty(result);
    }

    [Fact]
    public async Task FailedOperationMarksContextAsFailedAsync() {
        await using var context = new DbContext(testDb);

        await Assert.ThrowsAsync<DatabaseExecutionException>(async () =>
            await context.ExecuteAsync("INVALID SQL;", ct: TestContext.Current.CancellationToken));

        Assert.Equal(DbContextState.Failed, context.State);
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await context.ScalarAsync("SELECT 1;", ct: TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task DisposeAsyncClosesContext() {
        var context = new DbContext(testDb);

        await context.ExecuteAsync("SELECT 1;", ct: TestContext.Current.CancellationToken);
        await context.DisposeAsync();

        Assert.Equal(DbContextState.Closed, context.State);
    }
}
