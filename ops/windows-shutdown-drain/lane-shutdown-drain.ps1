# BRAIN-350: drain the WSL lane runner when Windows is shut down or restarted, before WSL is killed.
#
# WSL gets no graceful systemd stop on a Windows shutdown, and Windows Home has no Group Policy logoff scripts, so this
# runs as a hidden window in the user's session (started at logon by a scheduled task, see README.md). Windows starts no new process once
# a shutdown has begun (wsl.exe dies with 0xC0000142), so the WSL side, lane-shutdown-drain.sh, is started now and held open. On
# WM_QUERYENDSESSION this blocks the shutdown with a visible reason, sends the held process `drain` (bounded), then lets Windows continue.
# The drain stops this runner's in-flight jobs with a `runner-shutdown` record, so their submitters hear at once instead of waiting
# for the queue to give up on a silent runner.
#
# -Account is the WSL account the runner runs as.
# -Check starts the WSL side, prints which agents a shutdown would drain, and exits. It drains nothing.
param(
  [string]$Distro = 'Ubuntu',
  [string]$Account = '_lanerunner',
  [string]$DrainScript = '/usr/local/lib/lane-broker/lane-shutdown-drain.sh',
  [int]$TimeoutSeconds = 60,
  [string]$LogPath = "$env:LOCALAPPDATA\lane-shutdown-drain.log",
  [switch]$Check
)

$ErrorActionPreference = 'Stop'

Add-Type -ReferencedAssemblies System.Windows.Forms -TypeDefinition @'
using System;
using System.Diagnostics;
using System.IO;
using System.Runtime.InteropServices;
using System.Threading;
using System.Windows.Forms;

public class LaneShutdownDrainForm : Form {
  const int WM_QUERYENDSESSION = 0x0011, WM_ENDSESSION = 0x0016;
  const long ENDSESSION_CLOSEAPP = 0x1; // an installer closing apps, not a shutdown
  const int RetryMs = 60000, ListTimeoutMs = 15000, AttachWaitMs = 10000;
  [DllImport("user32.dll", CharSet = CharSet.Unicode, SetLastError = true)] static extern bool ShutdownBlockReasonCreate(IntPtr hWnd, string reason);
  [DllImport("user32.dll")] static extern bool ShutdownBlockReasonDestroy(IntPtr hWnd);
  [DllImport("kernel32.dll", SetLastError = true)] static extern bool SetProcessShutdownParameters(uint level, uint flags);

  readonly string distro, drainCommand, logPath;
  readonly int timeoutMs;
  readonly object logLock = new object();
  readonly System.Windows.Forms.Timer retry = new System.Windows.Forms.Timer();
  readonly ManualResetEvent outputDone = new ManualResetEvent(false);
  volatile Process held;
  int attaching;
  bool drained;

  public LaneShutdownDrainForm(string distro, string drainCommand, int timeoutSeconds, string logPath) {
    this.distro = distro; this.drainCommand = drainCommand; this.timeoutMs = timeoutSeconds * 1000; this.logPath = logPath;
    ShowInTaskbar = false; WindowState = FormWindowState.Minimized; FormBorderStyle = FormBorderStyle.FixedToolWindow; Opacity = 0;
    // Windows asks higher levels first (default 0x280): the held wsl.exe must still be alive when this window is asked.
    if (!SetProcessShutdownParameters(0x3FF, 0)) Log("SetProcessShutdownParameters failed: " + Marshal.GetLastWin32Error());
    Attach();
    retry.Interval = RetryMs;
    retry.Tick += delegate { if (!drained && !Alive()) Attach(); };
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
      var output = p.StandardOutput.ReadToEndAsync();
      if (!p.WaitForExit(ListTimeoutMs)) { p.Kill(); throw new TimeoutException("wsl --list did not answer"); }
      var names = output.Result.Split(new[] { '\r', '\n' }, StringSplitOptions.RemoveEmptyEntries);
      return Array.Exists(names, n => string.Equals(n.Trim(), distro, StringComparison.OrdinalIgnoreCase));
    }
  }

  // The held process ends whenever WSL stops; the timer attaches again once the distro is back. Off the window's thread: a WSL
  // that does not answer must not stop this window from answering a shutdown.
  void Attach() {
    if (Interlocked.Exchange(ref attaching, 1) == 1) return;
    ThreadPool.QueueUserWorkItem(delegate {
      try {
        if (!DistroRunning()) return;
        // No quotes round the name: wsl.exe reads its raw command line and takes them as part of it (WSL_E_DISTRO_NOT_FOUND).
        var p = Process.Start(new ProcessStartInfo("wsl.exe", "-d " + distro + " -u root -- " + drainCommand) {
          UseShellExecute = false, CreateNoWindow = true, RedirectStandardInput = true, RedirectStandardOutput = true, RedirectStandardError = true,
        });
        outputDone.Reset();
        p.OutputDataReceived += delegate(object s, DataReceivedEventArgs e) {
          if (e.Data == null) outputDone.Set();
          else if (e.Data != "") Log("wsl: " + e.Data);
        };
        p.ErrorDataReceived += delegate(object s, DataReceivedEventArgs e) { if (!string.IsNullOrEmpty(e.Data)) Log("wsl: " + e.Data); };
        p.BeginOutputReadLine();
        p.BeginErrorReadLine();
        held = p;
      } catch (Exception e) {
        Log("could not start the WSL side: " + e.Message);
      } finally {
        Interlocked.Exchange(ref attaching, 0);
      }
    });
  }

  void Drain() {
    for (int waited = 0; Thread.VolatileRead(ref attaching) == 1 && waited < AttachWaitMs; waited += 100) Thread.Sleep(100);
    var p = held;
    if (!Alive()) { Log("nothing drained: WSL is not running, or its held process is gone"); return; }
    p.StandardInput.Write("drain\n");
    p.StandardInput.Flush();
    if (!p.WaitForExit(timeoutMs)) { Log("the drain did not finish in " + timeoutMs + " ms; continuing shutdown"); return; }
    outputDone.WaitOne(2000); // the last output lines reach the log
    Log("exit " + p.ExitCode);
  }

  protected override void WndProc(ref Message m) {
    if (m.Msg == WM_QUERYENDSESSION && !drained && (m.LParam.ToInt64() & ENDSESSION_CLOSEAPP) == 0) {
      drained = true;
      if (!ShutdownBlockReasonCreate(Handle, "Stopping lane runner work so it moves to another machine")) Log("ShutdownBlockReasonCreate failed: " + Marshal.GetLastWin32Error());
      try { Drain(); }
      catch (Exception e) { Log("failed: " + e.Message); }
      finally { ShutdownBlockReasonDestroy(Handle); }
    } else if (m.Msg == WM_ENDSESSION && m.WParam == IntPtr.Zero && drained) {
      drained = false;
      Log("the shutdown was cancelled; a drained runner takes no work until `lane undrain` or the next WSL start (README.md)");
      if (!Alive()) Attach();
    }
    base.WndProc(ref m);
  }
}
'@

if ($Check) {
  'check' | & wsl.exe -d $Distro -u root -- $DrainScript $Account
  exit $LASTEXITCODE
}

[System.Windows.Forms.Application]::Run((New-Object LaneShutdownDrainForm($Distro, "$DrainScript $Account", $TimeoutSeconds, $LogPath)))
