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
  $command = @(Get-Command $Path -CommandType Application -ErrorAction Stop)[0]
  Write-Verbose "  $($command.Source) $($Argv -join ' ')"
  & $command.Path @Argv
  if ($LASTEXITCODE -ne 0) {
    throw "'$Path' failed with exit code $LASTEXITCODE."
  }
}

function RunDotnet {
  param([string[]] $Argv = @())
  RunCommand "dotnet" $Argv
}

$stopWatch = [System.Diagnostics.Stopwatch]::StartNew()

$rootDir = $PSScriptRoot
$srcDir = Join-Path $rootDir 'src'

$projectName = (Get-Item $rootDir).Name
$projectPath = Join-Path $rootDir "$projectName.slnx"

if ($Project) {
  $projectName = $Project

  switch ($Action) {
    "Test" { $projectPath = Join-Path $srcDir "$projectName.Tests" "$projectName.Tests.csproj" }
    Default { $projectPath = Join-Path $srcDir $projectName "$projectName.csproj" }
  }
}

try {
  $argv = @()

  if ($Clean) {
    $argv = @('clean', $projectPath, '-c', $Configuration, '--nologo', '--verbosity', 'quiet')
  }

  if ($ForceRestore) {
    $argv = @('restore', $projectPath, '--force', '--force-evaluate', '--no-cache', '--nologo', '--verbosity', 'quiet')
  }
  else {
    $argv = @('restore', $projectPath, '--nologo', '--verbosity', 'quiet')
  }

  switch ($Action) {
    "Pack" { $argv = @('pack', $projectPath, '-c', $Configuration, '--include-symbols', '--include-source', '--no-restore', '--nologo') }
    "Build" { $argv = @('build', $projectPath, '-c', $Configuration, '--no-restore', '--nologo') }
    "Test" { $argv = @('test', $projectPath, '-c', $Configuration, '--no-restore', '--nologo') }
  }

  RunDotnet $argv
}
finally {
  $stopWatch.Stop()
  [pscustomobject]@{
    Elapsed = $stopWatch.Elapsed
    Project = $projectPath
    Args    = $argv -join ' '
  }
  | Format-Table -AutoSize -Wrap
}
