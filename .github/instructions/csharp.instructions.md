# C# Coding Instructions

## General Conventions

- Target modern .NET (net10.0+) with nullable reference types enabled (`<Nullable>enable</Nullable>`).
- Use file-scoped namespaces (`namespace Foo;`) for all source files.
- Use `var` when the type is apparent; prefer explicit types when it aids clarity.
- Prefer expression-bodied members for simple, single-expression properties, indexers, and accessors.
- Use `readonly struct` for immutable value types.
- Use `sealed` classes where inheritance is not intended.
- Private fields use `_camelCase` prefix (e.g., `_state`, `_value`).
- Constants and public static fields use `PascalCase`.
- Sort `using` directives alphabetically with `System.*` namespaces first.
- Place `using` directives inside the namespace.

## Formatting

- 4-space indentation for C# files.
- Opening braces on the same line as the declaration (`csharp_new_line_before_open_brace = none`).
- `else`, `catch`, and `finally` on new lines.
- No space after cast operators.
- Space after keywords in control flow statements.
- Max line length: 120 characters.

## Null Handling

- Enable nullable reference types; annotate all nullable types explicitly with `?`.
- Prefer null-conditional operators (`?.`) and null-coalescing operators (`??`) over null checks.
- Use `ArgumentNullException.ThrowIfNull` or explicit null checks for public API entry points.
- Avoid returning `null` from methods; prefer `Option<T>` or explicit result types.

## Types and Patterns

- Prefer `readonly struct` for discriminated union-like types (e.g., `Option<T>`, `Result<T, E>`).
- Use pattern matching (`switch` expressions, `is` patterns) for exhaustive case handling.
- Use extension methods in static classes named `{Type}Extensions` (e.g., `IDbConnectionExtensions`).
- Use `Func<T, U>` and `Action<T>` delegates rather than custom delegate types.

## Async/Await

- Suffix async methods with `Async` (e.g., `ExecuteAsync`, `QueryAsync`).
- Accept optional `CancellationToken?` as the last parameter in async methods.
- Use `Task<T>` for async operations; use `ValueTask<T>` where allocation reduction is important.
- Prefer `await` over `.Result` or `.Wait()`.

## Error Handling

- Use typed exception classes derived from `Exception` for domain-specific errors (e.g., `DatabaseConnectionException`).
- Catch specific exceptions; re-throw as domain exceptions with context messages.
- Do not swallow exceptions silently.

## XML Documentation

- Document all public types and members with `<summary>` XML doc comments.
- Use `<typeparam>`, `<param>`, and `<returns>` tags where applicable.
- Keep summaries concise and accurate.

## Testing

- Name test methods clearly to describe the scenario (e.g., `Option_Some_ReturnsValue`).
- Use `xUnit` for tests; prefer `[Fact]` for single-case tests and `[Theory]` with `[InlineData]` for parameterized tests.
- Arrange-Act-Assert pattern; separate sections with blank lines.

## Project Structure

- Solution at root; source projects under `src/`, test projects under `src/{project}.Tests`.
- Each project in its own subdirectory.
- Build scripts at the solution root.
- `global.json` at the solution root to pin the .NET SDK version.
