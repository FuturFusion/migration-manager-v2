package worker

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func firstBootScript(t *testing.T) string {
	t.Helper()

	data, err := embeddedScripts.ReadFile("scripts/first-boot.ps1")
	require.NoError(t, err)

	return strings.ReplaceAll(string(data), "\r\n", "\n")
}

// firstBootFunction returns the text of a top-level PowerShell function of the runner.
func firstBootFunction(t *testing.T, script string, name string) string {
	t.Helper()

	// A function header may carry its parameters ("function name($a) {"); a function ends with "}" at the start of a line
	// and a blank line (the C# here-string of flush-hives ends with "}" and "'@").
	loc := regexp.MustCompile(`\nfunction ` + regexp.QuoteMeta(name) + `[ (]`).FindStringIndex(script)
	require.NotNil(t, loc, "function %s", name)
	start := loc[0] + 1
	end := strings.Index(script[start:], "\n}\n\n")
	require.NotEqual(t, -1, end, "end of function %s", name)

	return script[start : start+end+3]
}

// requireOrder checks that each text occurs exactly once and in the given order.
func requireOrder(t *testing.T, script string, texts ...string) {
	t.Helper()
	require.Empty(t, scriptOrderError(script, texts...))
}

// Return the first broken constraint so the same checks can run on mutated scripts.
func scriptOrderError(script string, texts ...string) string {
	last := -1
	for _, text := range texts {
		if strings.Count(script, text) != 1 {
			return "expected exactly one occurrence of " + text
		}

		at := strings.Index(script, text)
		if at <= last {
			return "out of order " + text
		}

		last = at
	}

	return ""
}

func TestFirstBootViosockGate(t *testing.T) {
	script := firstBootScript(t)
	gate := firstBootFunction(t, script, "test-viosock-affected")

	// The whole gate is one try/catch; every way out but a parsed fixed version is "affected".
	require.True(t, strings.HasPrefix(gate, "function test-viosock-affected {\n  try {\n"))
	require.Contains(t, gate, "  } catch {\n    return @($true, \"viosock version unknown: $($_.Exception.Message)\")\n  }\n}\n")
	require.Equal(t, 1, strings.Count(gate, "return @($false,"))
	require.Equal(t, 6, strings.Count(gate, "return @($true,"))
	require.Contains(t, gate, `$inf = "$env:SystemRoot\INF\oem-viosock.inf"`)
	require.Contains(t, gate, "$buffer = new-object byte[] 65537")
	require.Contains(t, gate, "$stream = [io.file]::Open($inf, 'Open', 'Read', 'ReadWrite')")
	requireOrder(t, gate, "while ($count -lt $buffer.Length) {", "$n = $stream.Read($buffer, $count, $buffer.Length - $count)", "if ($n -eq 0) { break }", "$stream.Dispose()", "if ($count -gt 65536) { return @($true,")
	require.NotContains(t, gate, "ReadAllLines")
	require.Contains(t, gate, `'^\s*DriverVer\s*=\s*([0-9]{2}/[0-9]{2}/[0-9]{4})\s*,\s*([0-9]{1,5})\.([0-9]{1,5})\.([0-9]{1,5})\.([0-9]{1,5})\s*$'`)
	require.Contains(t, gate, "[datetime]::TryParseExact($matches[1], 'MM/dd/yyyy', $culture, [globalization.datetimestyles]::None, [ref]$date)")
	require.Contains(t, gate, "$culture = [globalization.cultureinfo]::InvariantCulture")
	require.Contains(t, gate, "foreach ($i in 2..5) {")
	require.Contains(t, gate, "[uint16]::TryParse($matches[$i], [ref]$value)")
	requireOrder(t, gate, "if ($parts[3] -le 30299) { return @($true,", "return @($false, \"viosock $version\")")

	// Decided once, after the protection and before the run counter, admission and the step order.
	requireOrder(t, script, "$aclReady = $true", "\n$gate = test-viosock-affected\n$agentLast = [bool]$gate[0]\n", `$counter = "$state\runs"`, "$canRun =", "$steps = @()")
}

func TestFirstBootAgentOrder(t *testing.T) {
	script := firstBootScript(t)

	// The gate selects only the order and the deferral.
	requireOrder(t, script, "if (-not $agentLast) { $steps += 'agent' }", "foreach ($step in 'disk', 'net') {", "if ($agentLast) { $steps += 'agent' }")
	require.Contains(t, script, "  if ($step -eq 'agent' -and $agentLast) {\n    # Defer while")
	require.Equal(t, 1, strings.Count(script, `write-state "$state\agent.deferred"`))
	require.Less(t, strings.Index(script, "if ($step -eq 'agent' -and $agentLast) {"), strings.Index(script, `write-state "$state\agent.deferred"`))

	// The deferral decides before the child runs, never fails on a missing agent service, and looks one attempt ahead.
	requireOrder(t, script, "if ($step -eq 'agent' -and $agentLast) {", "$existing = get-service -name 'Incus-Agent' -erroraction silentlycontinue", "write-log \"Starting $step\"", "$code = invoke-child $step $path")
	require.Contains(t, script, "    if ($reboot) {\n      $reason = 'restart for network changes first'\n    } elseif ($netOpen -and (test-eligible 'net' ($runs + 1))) {\n")

	// Admission and eligibility honour an existing deferral marker in both gate states.
	require.Contains(t, script, "\n$agentOpen = -not (test-path \"$state\\agent.done\") -and -not (test-path \"$state\\agent.failed\")\n")
	eligible := firstBootFunction(t, script, "test-eligible")
	require.NotContains(t, eligible, "$agentLast")
	require.Contains(t, eligible, "\n  if ($attempt -le 3) { return $true }\n")
	require.Contains(t, eligible, `return ($step -eq 'agent' -and $attempt -eq 4 -and (test-path "$state\agent.deferred"))`)
	require.Contains(t, script, "$canRun = ($runs + 1) -le 3 -or ($agentOpen -and (test-eligible 'agent' ($runs + 1)))")
	require.Contains(t, script, "  if (-not $canRun -or -not (test-eligible $step $runs)) {\n    $retry[$step] = 'run limit reached'\n    continue\n  }\n")
	require.Contains(t, script, "} elseif ($pending.count -eq 0 -or -not (test-any-eligible $pending ($runs + 1))) {")
}

func TestFirstBootRegistryFlush(t *testing.T) {
	script := firstBootScript(t)

	// Only recovery may mark a specific step done outside the ordinary loop.
	require.Equal(t, 1, strings.Count(script, `write-state "$state\$step.done"`))
	require.NotRegexp(t, `(?i)write-state\s+"\$state\\[a-z]+\.done"`, strings.Replace(script, `write-state "$state\net.done"`, "", 1))
	done := regexp.MustCompile(`(?s)\$flush = flush-hives\s+if \(\$flush -ne 0\) \{ throw "[^"]*" \}\s+write-state "\$state\\\$step\.done"`)
	require.Regexp(t, done, script)

	// The restart flushes first and warns on a failed flush.
	restart := regexp.MustCompile(`(?s)if \(\$reboot -or \$netRetry\) \{\s+foreach [^\n]*\n\s+if \(\$reboot\) \{\s+write-log 'Requesting reboot for network changes'\s+\} else \{\s+write-log 'Requesting reboot to retry the network changes'\s+\}\s+\$flush = flush-hives\s+if \(\$flush -ne 0\) \{ write-log "WARNING: [^"]*" \}\s+request-restart\s+exit 0`)
	checkFirstBootMutants(t, script, func(s string) string {
		if !restart.MatchString(s) {
			return "expected the restart flush and warning before request-restart"
		}

		return ""
	}, []firstBootMutation{
		{"skip restart flush", "\n  $flush = flush-hives\n", "\n"},
		{"skip restart warning", "WARNING: registry flush before the restart failed", "flush failed"},
	})

	flush := firstBootFunction(t, script, "flush-hives")
	require.NotContains(t, flush, "return -1")
	require.True(t, strings.HasPrefix(flush, "function flush-hives {\n  if ($script:flushUnavailable) { return 0 }\n  foreach ($hive in 'SYSTEM', 'SOFTWARE') {\n"))
	beforeCatch, afterCatch, ok := strings.Cut(flush, "    } catch {\n      $script:flushUnavailable = $true\n      write-log \"WARNING: registry flush unavailable: $($_.Exception.Message)\"\n      return 0\n    }\n")
	require.True(t, ok, "missing cached warning for an unavailable flush helper")
	require.NotContains(t, beforeCatch, "write-log")
	requireOrder(t, beforeCatch, "    try {\n      if (-not ('MigrationManagerHiveFlush' -as [type])) {",
		"$env:TEMP = $state", "$env:TMP = $state", "add-type -typedefinition",
		"public static int Flush(string subKey) {",
		"int rc = RegOpenKeyEx(new IntPtr(unchecked((int)0x80000002)), subKey, 0, 0x20019, out key);",
		"    try {\n      return RegFlushKey(key);",
		"        } finally {\n          $env:TEMP = $temp\n          $env:TMP = $tmp\n        }",
		"$rc = [MigrationManagerHiveFlush]::Flush($hive)")
	requireOrder(t, afterCatch, "    if ($rc -ne 0) {\n      write-log \"Registry flush failed: $hive rc=$rc\"\n      return $rc\n    }\n",
		`write-log "Registry flushed: $hive`)
}

func netRecoveryError(script string) string {
	_, recovery, ok := strings.Cut(script, `$partial = 'possible partial transfer, manual recovery'`)
	if !ok || strings.Count(script, "invoke-child ") != 2 {
		return "expected only verification and the ordinary child invocation"
	}

	recovery, _, ok = strings.Cut(recovery, "$steps = @()")
	if !ok || regexp.MustCompile(`(?i)shutdown|request-restart|\$reboot|\$netRetry|\$canRun|test-eligible`).MatchString(recovery) {
		return "recovery must precede admission to the step loop and never request restart"
	}

	return scriptOrderError(script,
		"if ($Verify) { $option = ' -Verify' }", `& ''{0}''{4} *>&1`, "$logs[$step], $prefix, $option",
		`write-state $counter "$runs"`, "$unsupported = $PSVersionTable.PSVersion.Major -lt 3",
		`if ((test-path "$state\net.started") -and -not (test-path "$state\net.done") -and -not (test-path "$state\net.failed")) {`,
		"$verified = $false", "if ($unsupported) {\n      write-log", `elseif (-not (test-path -literalpath $scripts['net'] -pathtype leaf))`,
		"$verifyCode = invoke-child 'net' $scripts['net'] -Verify", "if ($verifyCode -eq 0) {\n        $flush = flush-hives",
		"$verified = $flush -eq 0 -and -not $script:flushUnavailable\n      }",
		"if ($verified) {\n      "+`write-state "$state\net.done"`, "} else {\n      "+`write-state "$state\net.failed" $partial`,
		"$steps = @()", "\nforeach ($step in $steps) {", `if ((test-path "$state\$step.done") -or (test-path "$state\$step.failed")) { continue }`,
		"$code = invoke-child $step $path")
}

func TestFirstBootNetVerification(t *testing.T) {
	script := firstBootScript(t)
	require.Empty(t, netRecoveryError(script))
	for _, tc := range []struct{ name, from, to string }{
		{"timeout", "$verifyCode -eq 0", "$verifyCode -eq 0 -or $verifyCode -eq 124"},
		{"restart", "$verifyCode -eq 0", "$verifyCode -eq 0 -or $verifyCode -eq 3010"},
		{"cached unavailable", " -and -not $script:flushUnavailable", ""},
		{"replay", "$scripts['net'] -Verify", "$scripts['net']"},
		{"retry after failure", `-or (test-path "$state\$step.failed")) { continue }`, ") { continue }"},
		{"restart helper", "$verified = $false", "$verified = $false\n  request-restart"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mutant := strings.Replace(script, tc.from, tc.to, 1)
			require.NotEqual(t, script, mutant)
			require.NotEmpty(t, netRecoveryError(mutant))
		})
	}
}

func TestFirstBootChildTimeoutAndRestartOrder(t *testing.T) {
	script := firstBootScript(t)

	// Every timed-out child is ended with its tree first; then the agent throws and disk or net count as a retry.
	invoke := firstBootFunction(t, script, "invoke-child")
	requireOrder(t, invoke, "taskkill.exe\" /pid $p.Id /t /f | out-null } catch { }", "try { $p.Kill() } catch { }", "if (-not $p.WaitForExit(30000)) {", "did not stop", "    if ($step -eq 'agent') {\n      throw", "return 124")
	require.NotContains(t, invoke, "2>&1 | out-null")
	require.Contains(t, script, "} elseif ($code -eq 124 -and $step -ne 'agent') {")

	// The restart for network changes comes before the cleanup and before the FAILED report.
	requireOrder(t, script, "write-log 'Requesting reboot for network changes'", "write-log 'All steps done, cleaning up'", "} elseif ($pending.count -eq 0 -or -not (test-any-eligible")
}

func TestFirstBootNetRetryRestartAndTrapHint(t *testing.T) {
	script := firstBootScript(t)

	// A deferral for a pending network step requests a restart; a deferral for a due restart needs no second reason.
	requireOrder(t, script, "      write-log \"Incus agent install deferred: $reason (Incus-Agent service: $status)\"\n      if (-not $reboot) { $netRetry = $true }\n      continue\n", "if ($reboot -or $netRetry) {")
	require.Equal(t, 1, strings.Count(script, "$netRetry = $true"))
	require.Equal(t, 1, strings.Count(script, "shutdown /r /t 0"))

	// A successful fallback already requested the restart needed by the deferred agent.
	checkFirstBootMutants(t, script, firstBootTrapError, []firstBootMutation{
		{"hint after restart", "-not $fallbackOK -and $agentLast", "$agentLast"},
	})
	require.NotContains(t, script, "agentDeferred")
}

func TestFirstBootDurableState(t *testing.T) {
	script := firstBootScript(t)

	// Every state file goes through write-state: the counter and all markers survive an unclean stop (lab case E).
	require.NotContains(t, script, "WriteAllText")
	write := firstBootFunction(t, script, "write-state")
	require.Contains(t, write, "$stream = new-object io.filestream($path, [io.filemode]::Create, [io.fileaccess]::Write, [io.fileshare]::None, 4096, [io.fileoptions]::WriteThrough)")
	requireOrder(t, write, "  try {\n    $stream.Write($bytes, 0, $bytes.Length)",
		"if ($PSVersionTable.PSVersion.Major -ge 3) { $stream.Flush($true) } else { $stream.Flush() }",
		"  } finally {\n    $stream.Dispose()\n  }")
	require.Equal(t, 8, strings.Count(script, "write-state "), "the eight calls")
	for _, call := range []string{
		`write-state $counter "$runs"`,
		`write-state "$state\net.done" ([datetime]::UtcNow.ToString('o'))`,
		`write-state "$state\net.failed" $partial`,
		`write-state "$state\$step.failed" 'PowerShell version unsupported'`,
		`write-state "$state\$step.failed" 'script missing, inputs kept'`,
		`write-state "$state\agent.deferred" ([datetime]::UtcNow.ToString('o'))`,
		`write-state "$state\$step.done" ([datetime]::UtcNow.ToString('o'))`,
		`write-state "$state\$step.failed" $reason`,
	} {
		require.Equal(t, 1, strings.Count(script, call), call)
	}

	requireOrder(t, script, "\nfunction write-state(", "$aclReady = $true", `$counter = "$state\runs"`)

	// A counter that an unclean stop emptied counts as one run; it no longer stops every later boot.
	require.NotContains(t, script, "Malformed runs counter")
	require.Contains(t, script, "\n  $value = [io.file]::ReadAllText($counter).Trim()\n  if ($value -match '^[0-9]+$') {\n    $runs = [int]$value\n  } else {\n"+
		"    # A counter that an unclean stop left as NUL bytes proves only that one run started.\n"+
		"    write-log \"WARNING: runs counter unreadable ($($value.Length) characters), counted as one run\"\n    $runs = 1\n  }\n"+
		"} catch [io.filenotfoundexception] {\n  $runs = 0\n}\n")
}

type firstBootMutation struct{ name, from, to string }

func checkFirstBootMutants(t *testing.T, script string, check func(string) string, cases []firstBootMutation) {
	t.Helper()
	require.Empty(t, check(script))
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mutant := strings.Replace(script, tc.from, tc.to, 1)
			require.NotEqual(t, script, mutant)
			require.NotEmpty(t, check(mutant))
		})
	}
}

func moveFirstBootBlock(t *testing.T, script, name, first, next, before string) firstBootMutation {
	t.Helper()
	start := strings.Index(script, first)
	end := strings.Index(script, next)
	require.NotEqual(t, -1, start, first)
	require.Greater(t, end, start, next)
	rest := script[:start] + script[end:]
	require.Equal(t, 1, strings.Count(rest, before), before)

	return firstBootMutation{name, script, strings.Replace(rest, before, script[start:end]+before, 1)}
}

func firstBootTrapError(script string) string {
	_, trap, found := strings.Cut(script, "\ntrap {\n")
	trap, _, closed := strings.Cut(trap, "\n}\n")
	if !found || !closed || !strings.HasPrefix(trap, "  if (-not $aclReady) { stop-unsafe }\n") {
		return "the trap must handle unsafe ACLs first"
	}

	if strings.Count(trap, "write-log") != 2 || strings.Contains(trap, "$netRetry") || strings.Contains(trap, "flush-hives") {
		return "unexpected logging, retry or flush in the trap"
	}

	return scriptOrderError(strings.Join(strings.Fields(trap), " "),
		`$original = $_ $fallbackOK = $false $restartFailure = $null`,
		`if ($reboot -and -not $script:restartRequested) { try { request-restart $fallbackOK = $true } catch { $restartFailure = $_ } }`,
		`$message = "ERROR: $($original.Exception.Message)" if ($null -ne $restartFailure) { $message += " / $($restartFailure.Exception.Message)" }`,
		`try { write-log $message if (-not $fallbackOK -and $agentLast -and `+
			`-not (test-path "$state\agent.done") -and -not (test-path "$state\agent.failed")) { `+
			`write-log 'Restart the VM to continue the first-boot steps' } } catch { [console]::Error.WriteLine($message) } exit 1`)
}

func outstandingRestartError(script string) string {
	for _, check := range []func(string) string{firstBootTrapError, netRecoveryError} {
		err := check(script)
		if err != "" {
			return err
		}
	}

	if strings.Count(script, "$reboot =") != 2 || strings.Count(script, "$script:restartRequested =") != 2 ||
		strings.Count(script, "shutdown /r /t 0") != 1 || strings.Count(script, "request-restart") != 3 {
		return "unexpected restart assignments or requests"
	}

	return scriptOrderError(strings.Join(strings.Fields(script), " "),
		"$reboot = $false", "$script:restartRequested = $false",
		`function request-restart { $script:restartRequested = $true shutdown /r /t 0 `+
			`if ($LASTEXITCODE -ne 0) { throw "REBOOT REQUEST FAILED ($LASTEXITCODE)" } }`,
		"trap {", "$code = invoke-child $step $path",
		"if ($code -eq 0 -or ($step -eq 'net' -and $code -eq 3010)) {",
		`$flush = flush-hives if ($flush -ne 0) { throw "Registry flush failed before marking $step done (rc=$flush)" } `+
			`write-state "$state\$step.done" ([datetime]::UtcNow.ToString('o')) if ($code -eq 3010) { $reboot = $true }`,
		"if ($reboot -or $netRetry) {", "request-restart exit 0 }")
}

func TestFirstBootOutstandingRestart(t *testing.T) {
	script := firstBootScript(t)
	require.Equal(t, 1, strings.Count(firstBootFunction(t, script, "request-restart"), "shutdown /r /t 0"))
	const arm = "\n    if ($code -eq 3010)"
	const afterArm = "\n  } elseif ($code -eq 124"
	const guard = "$reboot -and -not $script:restartRequested"
	checkFirstBootMutants(t, script, outstandingRestartError, []firstBootMutation{
		moveFirstBootBlock(t, script, "arm before flush", arm, afterArm, "\n    $flush = flush-hives"),
		moveFirstBootBlock(t, script, "arm before done", arm, afterArm, "\n    "+`write-state "$state\$step.done"`),
		{"repeat request", guard, "$reboot"},
		{"retry fallback", guard, "($reboot -or $netRetry) -and -not $script:restartRequested"},
		moveFirstBootBlock(t, script, "log before fallback", "\n    write-log $message", "\n    if (-not $fallbackOK", "\n  if ("+guard),
		moveFirstBootBlock(t, script, "late request flag", "\n  $script:restartRequested = $true", "\n  shutdown /r /t 0",
			"\n  if ($LASTEXITCODE -ne 0) {\n    throw \"REBOOT REQUEST FAILED"),
		{"ignore exit code", "  if ($LASTEXITCODE -ne 0) {\n    throw \"REBOOT REQUEST FAILED ($LASTEXITCODE)\"\n  }\n", ""},
		{"lose original", "$original.Exception.Message", "$_.Exception.Message"},
		{"lose restart failure", "$restartFailure = $_", "$restartFailure = $null"},
		{"recovery restart", "$verified = $false", "$verified = $false\n  request-restart"},
		{"recovery arm", "$verified = $false", "$verified = $false\n  $reboot = $true"},
	})
}

func childLaunchError(script string) string {
	return scriptOrderError(strings.Join(strings.Fields(script), " "),
		"function invoke-child(",
		`try { $p = start-process powershell.exe -argumentlist $cmd -passthru } catch { `+
			`if ($Verify) { write-log "Cannot start net -Verify ($($_.Exception.Message))" return 2 } `+
			`return @{ LaunchError = $_.Exception.Message } } $handle = $p.Handle if (-not $p.WaitForExit(300000)) {`,
		`taskkill.exe" /pid $p.Id /t /f | out-null } catch { }`, `try { $p.Kill() } catch { }`,
		`if (-not $p.WaitForExit(30000)) { throw "$step timed out after 300 seconds and did not stop, stopping this run" }`,
		`if ($step -eq 'agent') { throw "$step timed out after 300 seconds, stopping this run" }`,
		"return 124 } return $p.ExitCode }",
		`$code = invoke-child $step $path if ($code -is [hashtable]) { `+
			`$retry[$step] = "Cannot start $step ($($code.LaunchError))" write-log $retry[$step] continue } `+
			`write-log "$step exited with code $code" if ($step -eq 'agent' -and $code -eq 0) {`,
		"if ($code -eq 0 -or ($step -eq 'net' -and $code -eq 3010)) {",
		"} elseif ($code -eq 124 -and $step -ne 'agent') {",
		"} elseif ($code -eq 2 -and $step -ne 'agent') {", `$retry[$step] = "exit $code, see $($logs[$step])"`)
}

func TestFirstBootChildLaunchFailure(t *testing.T) {
	script := firstBootScript(t)
	require.Equal(t, 1, strings.Count(firstBootFunction(t, script, "invoke-child"), "start-process "))
	const result = "return @{ LaunchError = $_.Exception.Message }"
	const retry = `$retry[$step] = "Cannot start $step ($($code.LaunchError))"`
	checkFirstBootMutants(t, script, childLaunchError, []firstBootMutation{
		{"rethrow", result, "throw"},
		{"exit one", result, "return 1"},
		{"exit two", result, "return 2"},
		{"timeout", result, "return 124"},
		{"no reason", result, "return $null"},
		{"ignore result", "if ($code -is [hashtable])", "if ($false)"},
		{"no retry", retry, ""},
		{"no continue", retry + "\n    write-log $retry[$step]\n    continue", retry + "\n    write-log $retry[$step]"},
		{"retry verification", "      return 2\n", "      " + result + "\n"},
		moveFirstBootBlock(t, script, "catch wait errors", "\n  } catch {\n    if ($Verify) {", "\n  $handle = $p.Handle", "\n  return $p.ExitCode"),
	})
}

func inputApplicabilityError(script string) string {
	const failed = `write-state "$state\$step.failed" 'script missing, inputs kept'`
	if strings.Count(script, failed) != 1 {
		return "expected one durable missing-script failure"
	}

	return scriptOrderError(strings.Join(strings.Fields(script), " "),
		`function test-step-input($step) { if ($step -eq 'disk') { return (test-path -literalpath 'C:\migration_manager_disk_ids') } `+
			`if ($step -eq 'net') { return ((test-path -literalpath 'C:\migration_manager_nics') -or `+
			`(test-path -literalpath 'C:\migration_manager_old_guids')) } return $false }`,
		"$verifyCode = invoke-child 'net' $scripts['net'] -Verify", `write-state "$state\net.failed" $partial`, "$steps = @()",
		`foreach ($step in 'disk', 'net') { if ((test-path $scripts[$step]) -or (test-path "$state\$step.failed") -or `+
			`(test-path "$state\$step.done") -or (test-step-input $step)) { $steps += $step } }`,
		`foreach ($step in $steps) { if ((test-path "$state\$step.done") -or (test-path "$state\$step.failed")) { continue }`,
		`if ($unsupported) { write-state "$state\$step.failed" 'PowerShell version unsupported' continue }`,
		`if ($step -ne 'agent' -and -not (test-path -literalpath $scripts[$step] -pathtype leaf)) { `+failed+
			` write-log "$step failed - script missing, inputs kept" continue }`,
		"if (-not $canRun -or -not (test-eligible $step $runs)) {", "$code = invoke-child $step $path",
		`if ($pending.count -eq 0 -and $failed.count -eq 0) { write-log 'All steps done, cleaning up' `+
			`$files = @('C:\migration_manager_disk_ids', 'C:\migration_manager_nics', 'C:\migration_manager_old_guids', `+
			`$scripts['disk'], $scripts['net']) foreach ($file in $files) { if (test-path $file) { remove-item $file } }`)
}

func TestFirstBootInputApplicability(t *testing.T) {
	script := firstBootScript(t)
	const missing = "\n  if ($step -ne 'agent' -and"
	const eligibility = "\n  if (-not $canRun -or"
	const marker = `write-state "$state\$step.failed" 'script missing, inputs kept'`
	checkFirstBootMutants(t, script, inputApplicabilityError, []firstBootMutation{
		{"disk input", `test-path -literalpath 'C:\migration_manager_disk_ids'`, "$false"},
		{"NIC input", `test-path -literalpath 'C:\migration_manager_nics'`, "$false"},
		{"old GUIDs", `test-path -literalpath 'C:\migration_manager_old_guids'`, "$false"},
		{"both required", `migration_manager_nics') -or`, `migration_manager_nics') -and`},
		{"ignore inputs", "(test-step-input $step)", "$false"},
		{"skip missing child", missing, "\n  if ($false -and"},
		moveFirstBootBlock(t, script, "before verification", missing, eligibility, "\n$partial ="),
		moveFirstBootBlock(t, script, "before markers", missing, eligibility, "\n  "+`if ((test-path "$state\$step.done")`),
		moveFirstBootBlock(t, script, "before unsupported", missing, eligibility, "\n  if ($unsupported) {"),
		moveFirstBootBlock(t, script, "after eligibility", missing, eligibility, "\n  if ($step -eq 'agent' -and $agentLast)"),
		{"include agent", missing, "\n  if ("},
		{"retry missing child", marker, `$retry[$step] = 'script missing, inputs kept'`},
		{"non-durable", marker, `set-content "$state\$step.failed" 'script missing, inputs kept'`},
		{"clean failed", " -and $failed.count -eq 0", ""},
		{"clean pending", "$pending.count -eq 0 -and ", ""},
	})
}

func TestFirstBootDriverVerPattern(t *testing.T) {
	gate := firstBootFunction(t, firstBootScript(t), "test-viosock-affected")
	start := strings.Index(gate, "$line -match '")
	require.NotEqual(t, -1, start)
	rest := gate[start+len("$line -match '"):]
	end := strings.Index(rest, "'")
	require.NotEqual(t, -1, end)
	pattern := regexp.MustCompile("(?i)" + rest[:end])

	for line, match := range map[string]bool{
		"DriverVer = 07/22/2026,100.103.104.30200":           true,
		"DriverVer=07/22/2026,100.103.104.30300":             true,
		"  driverver = 01/10/2027 , 100.103.104.30300  ":     true,
		"DriverVer = ,100.103.104.30300":                     false,
		"DriverVer = 7/22/2026,100.103.104.30200":            false,
		"DriverVer = 07/22/26,100.103.104.30200":             false,
		"DriverVer = 07/22/2026,100.103.104.302000":          false,
		"DriverVer = 07/22/2026,100.103.30200":               false,
		"DriverVer = 07/22/2026,100.103.104.30200 ; comment": false,
		"DriverVer = 07/22/2026,100.103.104.30200.1":         false,
		"; DriverVer = 07/22/2026,100.103.104.30300":         false,
		"DriverVersion = 07/22/2026,100.103.104.30300":       false,
	} {
		require.Equal(t, match, pattern.MatchString(line), line)
	}
}
