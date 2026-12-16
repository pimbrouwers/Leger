[CmdletBinding()]
param (
  [Parameter(HelpMessage = "The relative project name.")]
  [string] $Project,

  [Parameter(HelpMessage = "The action to execute.")]
  [ValidateSet("Build", "Test", "Pack")]
  [string] $Action = "Build",

  [Parameter(HelpMessage = "The msbuild configuration to use.")]
  [ValidateSet("Debug", "Release")]
  [string] $Configuration = "Debug",

  [switch] $ForceRestore,

  [switch] $Clean
)

function RunCommand {
  param([Parameter(Mandatory)][string] $Path, [string[]] $Argv = @())
  $command = Get-Command $Path -CommandType Application -ErrorAction Stop
  Write-Verbose "  $($command.Source) $($Argv -join ' ')"
  & $command.Source @Argv
  if ($LASTEXITCODE -ne 0) {
    throw "'$Path' failed with exit code $LASTEXITCODE."
  }
}

function RunDotnet {
  param([string[]] $Argv = @())
  RunCommand "dotnet" $Argv
}

$rootDir = $PSScriptRoot
$srcDir = Join-Path $rootDir 'src'

$projectName = (Get-Item $rootDir).Name
if ($Project) {
  $projectName = $Project
}

$projectPath = Join-Path $rootDir "$projectName.slnx"

switch ($Action) {
  "Test" { $projectPath = Join-Path $srcDir "$projectName.Tests" "$projectName.Tests.csproj" }
  "Pack" { $projectPath = Join-Path $srcDir $projectName "$projectName.csproj" }
}

if ($Clean) {
  RunDotnet @('clean', $projectPath, '-c', $Configuration, '--nologo', '--verbosity', 'quiet')
}

if ($ForceRestore) {
  RunDotnet @('restore', $projectPath, '--force', '--force-evaluate', '--no-cache', '--nologo', '--verbosity', 'quiet')
}
else {
  RunDotnet @('restore', $projectPath, '--nologo', '--verbosity', 'quiet')
}

switch ($Action) {
  "Pack" { RunDotnet @('pack', $projectPath, '-c', $Configuration, '--include-symbols', '--include-source', '--no-restore', '--nologo') }
  "Build" { RunDotnet @('build', $projectPath, '-c', $Configuration, '--no-restore', '--nologo') }
  Default { RunDotnet @('test', $projectPath, '-c', $Configuration, '--no-restore', '--nologo') }
}
