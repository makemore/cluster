package main

import (
	"bytes"
	"encoding/binary"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
)

// `cluster install` makes `cluster app` start at login and stay running in the background, using what each
// OS already has: a launchd agent on macOS, a systemd user service on Linux, the Run key on Windows.

const launchdLabel = "com.makemore.cluster"

func cmdInstall(args []string) error {
	fs := flag.NewFlagSet("install", flag.ContinueOnError)
	path := fs.String("config", defaultConfigPath(), "config file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfgPath, err := filepath.Abs(*path)
	if err != nil {
		return err
	}
	// Fail now, not in a restart loop at every login.
	a, err := newApp(cfgPath)
	if err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	if exe, err = filepath.EvalSymlinks(exe); err != nil {
		return err
	}
	switch runtime.GOOS {
	case "darwin":
		err = installLaunchd(exe, cfgPath)
	case "linux":
		err = installSystemd(exe, cfgPath)
	case "windows":
		err = installWindows(exe, cfgPath)
	default:
		err = fmt.Errorf("install isn't supported on %s; run `cluster app` from your own service manager", runtime.GOOS)
	}
	if err != nil {
		return err
	}
	fmt.Printf("installed: cluster app starts at login and is running now\ndashboard: %s\n", a.url)
	if runtime.GOOS == "linux" {
		fmt.Println("on a server, also run `loginctl enable-linger` so it runs without anyone logged in")
	}
	return nil
}

func cmdUninstall() error {
	var errs []error
	switch runtime.GOOS {
	case "darwin":
		p := launchdPlist()
		exec.Command("launchctl", "bootout", fmt.Sprintf("gui/%d/%s", os.Getuid(), launchdLabel)).Run()
		errs = append(errs, removeIfExists(p))
	case "linux":
		exec.Command("systemctl", "--user", "disable", "--now", "cluster.service").Run()
		errs = append(errs, removeIfExists(systemdUnit()))
		exec.Command("systemctl", "--user", "daemon-reload").Run()
	case "windows":
		exec.Command("reg", "delete", windowsRunKey, "/v", "cluster", "/f").Run()
		exec.Command("taskkill", "/IM", "cluster-app.exe", "/F").Run()
		errs = append(errs, removeIfExists(windowsAppExe()))
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	fmt.Println("uninstalled; this machine's tasks go back to the queue when their leases run out")
	return nil
}

func removeIfExists(p string) error {
	if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func launchdPlist() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, "Library", "LaunchAgents", launchdLabel+".plist")
}

func installLaunchd(exe, cfg string) error {
	home, _ := os.UserHomeDir()
	p := launchdPlist()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(p, []byte(plist(exe, cfg, filepath.Join(home, "Library", "Logs", "cluster.log"), os.Getenv("PATH"))), 0o644); err != nil {
		return err
	}
	domain := fmt.Sprintf("gui/%d", os.Getuid())
	exec.Command("launchctl", "bootout", domain+"/"+launchdLabel).Run() // replace a running copy
	if out, err := exec.Command("launchctl", "bootstrap", domain, p).CombinedOutput(); err != nil {
		return fmt.Errorf("launchctl bootstrap: %v: %s", err, out)
	}
	return nil
}

func plist(exe, cfg, logPath, path string) string {
	x := func(s string) string {
		var b bytes.Buffer
		xml.EscapeText(&b, []byte(s))
		return b.String()
	}
	// KeepAlive on unsuccessful exit: restart after a crash, but stay stopped after Quit.
	// PATH: launchd's default is minimal, and harnesses usually live in Homebrew or ~/.local/bin.
	return `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key><string>` + launchdLabel + `</string>
	<key>ProgramArguments</key>
	<array><string>` + x(exe) + `</string><string>app</string><string>-config</string><string>` + x(cfg) + `</string></array>
	<key>EnvironmentVariables</key>
	<dict><key>PATH</key><string>` + x(path) + `</string></dict>
	<key>RunAtLoad</key><true/>
	<key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>
	<key>ProcessType</key><string>Interactive</string>
	<key>StandardOutPath</key><string>` + x(logPath) + `</string>
	<key>StandardErrorPath</key><string>` + x(logPath) + `</string>
</dict>
</plist>
`
}

func systemdUnit() string {
	dir, err := os.UserConfigDir()
	if err != nil {
		home, _ := os.UserHomeDir()
		dir = filepath.Join(home, ".config")
	}
	return filepath.Join(dir, "systemd", "user", "cluster.service")
}

func installSystemd(exe, cfg string) error {
	p := systemdUnit()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(p, []byte(unit(exe, cfg, os.Getenv("PATH"))), 0o644); err != nil {
		return err
	}
	for _, args := range [][]string{{"daemon-reload"}, {"enable", "cluster.service"}, {"restart", "cluster.service"}} {
		if out, err := exec.Command("systemctl", append([]string{"--user"}, args...)...).CombinedOutput(); err != nil {
			return fmt.Errorf("systemctl --user %s: %v: %s", strings.Join(args, " "), err, out)
		}
	}
	return nil
}

func unit(exe, cfg, path string) string {
	q := func(s string) string { // systemd quoting: double quotes, and % starts a specifier
		return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`, `%`, `%%`).Replace(s) + `"`
	}
	return fmt.Sprintf(`[Unit]
Description=cluster: worker and dashboard
After=network-online.target

[Service]
ExecStart=%s app -config %s
Environment=%s
Restart=on-failure
RestartSec=10

[Install]
WantedBy=default.target
`, q(exe), q(cfg), q("PATH="+path))
}

const windowsRunKey = `HKCU\Software\Microsoft\Windows\CurrentVersion\Run`

func windowsAppExe() string {
	return filepath.Join(os.Getenv("LOCALAPPDATA"), "cluster", "cluster-app.exe")
}

func installWindows(exe, cfg string) error {
	app := windowsAppExe()
	if err := os.MkdirAll(filepath.Dir(app), 0o755); err != nil {
		return err
	}
	data, err := os.ReadFile(exe)
	if err != nil {
		return err
	}
	if data, err = guiSubsystem(data); err != nil {
		return err
	}
	exec.Command("taskkill", "/IM", "cluster-app.exe", "/F").Run() // a running copy locks the file
	if err := os.WriteFile(app, data, 0o755); err != nil {
		return err
	}
	logPath := filepath.Join(filepath.Dir(app), "cluster.log")
	cmdline := fmt.Sprintf(`"%s" app -config "%s" -log "%s"`, app, cfg, logPath)
	if out, err := exec.Command("reg", "add", windowsRunKey, "/v", "cluster", "/t", "REG_SZ", "/d", cmdline, "/f").CombinedOutput(); err != nil {
		return fmt.Errorf("reg add: %v: %s", err, out)
	}
	// shortcut: the Run key starts it at login but won't restart it after a crash; use Task Scheduler if that matters.
	return exec.Command(app, "app", "-config", cfg, "-log", logPath).Start()
}

// guiSubsystem returns a copy of a Windows executable marked as a GUI program, so starting it at login
// opens no console window. One binary stays a normal CLI; the installed copy runs silently.
func guiSubsystem(exe []byte) ([]byte, error) {
	if len(exe) < 0x40 || string(exe[:2]) != "MZ" {
		return nil, errors.New("not a Windows executable")
	}
	pe := int(binary.LittleEndian.Uint32(exe[0x3c:]))
	off := pe + 4 + 20 + 68 // PE signature, COFF header, then Subsystem within the optional header
	if pe < 0 || off+2 > len(exe) || string(exe[pe:pe+4]) != "PE\x00\x00" {
		return nil, errors.New("not a Windows executable")
	}
	out := slices.Clone(exe)
	binary.LittleEndian.PutUint16(out[off:], 2) // IMAGE_SUBSYSTEM_WINDOWS_GUI
	return out, nil
}
