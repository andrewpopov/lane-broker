# BRAIN-350: drain the WSL lane runner when Windows is shut down or restarted, before WSL is killed.
#
# WSL gets no graceful systemd stop on a Windows shutdown, and Windows Home has no Group Policy logoff scripts, so this
# runs as a hidden window in the user's session (started at logon by a scheduled task, see README.md). Windows starts no new process once
# a shutdown has begun (wsl.exe dies with 0xC0000142), so the WSL side, lane-shutdown-drain.sh, is started now and held open. On
# WM_QUERYENDSESSION this blocks the shutdown with a visible reason, sends the held process `drain` (bounded), then lets Windows continue.
# The drain stops this runner's in-flight jobs with a `runner-shutdown` record, so their submitters hear at once instead of waiting
# for the queue to give up on a silent runner.
#
# -Check starts the WSL side, prints which agents a shutdown would drain, and exits. It drains nothing.
param(
  [string]$Distro = 'Ubuntu',
  [string]$DrainScript = '/usr/local/lib/lane-broker/lane-shutdown-drain.sh',
  [int]$TimeoutSeconds = 60,
  [string]$LogPath = "$env:LOCALAPPDATA\lane-shutdown-drain.log",
  [switch]$Check
)

$ErrorActionPreference = 'Stop'

if ($Check) {
  'check' | & wsl.exe -d $Distro -u root -- $DrainScript
  exit $LASTEXITCODE
}

Add-Type -ReferencedAssemblies System.Windows.Forms -TypeDefinition @'
using System;
using System.Diagnostics;
using System.IO;
using System.Runtime.InteropServices;
using System.Windows.Forms;

public class LaneShutdownDrainForm : Form {
  const int WM_QUERYENDSESSION = 0x0011, WM_ENDSESSION = 0x0016;
  const int RetryMs = 60000;
  [DllImport("user32.dll", CharSet = CharSet.Unicode)] static extern bool ShutdownBlockReasonCreate(IntPtr hWnd, string reason);
  [DllImport("user32.dll")] static extern bool ShutdownBlockReasonDestroy(IntPtr hWnd);
  [DllImport("kernel32.dll")] static extern bool SetProcessShutdownParameters(uint level, uint flags);

  readonly string distro, drainScript, logPath;
  readonly int timeoutMs;
  readonly object logLock = new object();
  readonly Timer retry = new Timer();
  Process held;
  bool drained;

  public LaneShutdownDrainForm(string distro, string drainScript, int timeoutSeconds, string logPath) {
    this.distro = distro; this.drainScript = drainScript; this.timeoutMs = timeoutSeconds * 1000; this.logPath = logPath;
    ShowInTaskbar = false; WindowState = FormWindowState.Minimized; FormBorderStyle = FormBorderStyle.FixedToolWindow; Opacity = 0;
    // Windows asks higher levels first (default 0x280): the held wsl.exe must still be alive when this window is asked.
    if (!SetProcessShutdownParameters(0x3FF, 0)) Log("SetProcessShutdownParameters failed: " + Marshal.GetLastWin32Error());
    Hold();
    retry.Interval = RetryMs;
    retry.Tick += delegate { if (!drained && !Alive()) Hold(); };
    retry.Start();
  }

  void Log(string line) {
    lock (logLock) { try { File.AppendAllText(logPath, DateTime.Now.ToString("s") + " " + line + Environment.NewLine); } catch { } }
  }

  bool Alive() { try { return held != null && !held.HasExited; } catch { return false; } }

  // wsl.exe would boot a stopped distro, and somebody may have stopped it on purpose (memory for a game).
  bool DistroRunning() {
    var psi = new ProcessStartInfo("wsl.exe", "--list --running --quiet") { UseShellExecute = false, CreateNoWindow = true, RedirectStandardOutput = true };
    psi.EnvironmentVariables["WSL_UTF8"] = "1";
    using (var p = Process.Start(psi)) {
      var names = p.StandardOutput.ReadToEnd().Split(new[] { '\r', '\n' }, StringSplitOptions.RemoveEmptyEntries);
      return Array.Exists(names, n => string.Equals(n.Trim(), distro, StringComparison.OrdinalIgnoreCase));
    }
  }

  // The held process ends whenever WSL stops; the timer starts it again once the distro is back.
  void Hold() {
    try {
      if (!DistroRunning()) return;
      if (held != null) held.Dispose();
      held = Process.Start(new ProcessStartInfo("wsl.exe", "-d " + distro + " -u root -- " + drainScript) {
        UseShellExecute = false, CreateNoWindow = true, RedirectStandardInput = true, RedirectStandardOutput = true, RedirectStandardError = true,
      });
      held.OutputDataReceived += delegate(object s, DataReceivedEventArgs e) { if (!string.IsNullOrEmpty(e.Data)) Log("wsl: " + e.Data); };
      held.ErrorDataReceived += delegate(object s, DataReceivedEventArgs e) { if (!string.IsNullOrEmpty(e.Data)) Log("wsl: " + e.Data); };
      held.BeginOutputReadLine();
      held.BeginErrorReadLine();
    } catch (Exception e) {
      Log("could not start the WSL side: " + e.Message);
    }
  }

  void Drain() {
    if (!Alive()) { Log("nothing drained: WSL is not running, or its held process is gone"); return; }
    held.StandardInput.Write("drain\n");
    held.StandardInput.Flush();
    if (held.WaitForExit(timeoutMs)) Log("exit " + held.ExitCode);
    else Log("the drain did not finish in " + timeoutMs + " ms; continuing shutdown");
  }

  protected override void WndProc(ref Message m) {
    if (m.Msg == WM_QUERYENDSESSION && !drained) {
      drained = true;
      ShutdownBlockReasonCreate(Handle, "Stopping lane runner work so it moves to another machine");
      try { Drain(); }
      catch (Exception e) { Log("failed: " + e.Message); }
      finally { ShutdownBlockReasonDestroy(Handle); }
    } else if (m.Msg == WM_ENDSESSION && m.WParam == IntPtr.Zero && drained) {
      drained = false;
      Log("the shutdown was cancelled; the runner takes no work until `lane undrain` or the next WSL start (README.md)");
    }
    base.WndProc(ref m);
  }
}
'@

[System.Windows.Forms.Application]::Run((New-Object LaneShutdownDrainForm($Distro, $DrainScript, $TimeoutSeconds, $LogPath)))
