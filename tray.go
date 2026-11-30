package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"math"
	"runtime"

	"fyne.io/systray"
)

var healthText = map[string]string{
	"starting": "Starting…",
	"ok":       "Healthy",
	"warn":     "Needs attention",
	"down":     "Can't reach the cluster",
}

var healthColor = map[string]color.NRGBA{
	"starting": {148, 163, 184, 255},
	"ok":       {34, 197, 94, 255},
	"warn":     {245, 158, 11, 255},
	"down":     {239, 68, 68, 255},
}

// runTray shows the status icon and its menu. It owns the main thread (macOS requires it) until quitTray.
func runTray(a *App, stop func()) {
	icons := map[string][]byte{}
	for h, c := range healthColor {
		icons[h] = dot(c)
	}
	systray.Run(func() {
		status := systray.AddMenuItem("", "")
		status.Disable()
		detail := systray.AddMenuItem("", "")
		detail.Disable()
		systray.AddSeparator()
		open := systray.AddMenuItem("Open dashboard", "")
		systray.AddSeparator()
		quit := systray.AddMenuItem("Quit cluster", "Stop this machine and hand its tasks back")
		shown := ""
		update := func() {
			st := a.state()
			if st.Health != shown {
				systray.SetIcon(icons[st.Health])
				shown = st.Health
			}
			status.SetTitle(healthText[st.Health])
			detail.SetTitle(summary(st))
			tip := summary(st)
			if len(st.Problems) > 0 {
				tip = st.Problems[0]
			}
			systray.SetTooltip("cluster: " + healthText[st.Health] + " · " + tip)
		}
		update()
		go func() {
			for {
				select {
				case <-a.changed:
					update()
				case <-open.ClickedCh:
					openBrowser(a.url)
				case <-quit.ClickedCh:
					quit.Disable()
					status.SetTitle("Stopping…")
					stop()
				}
			}
		}()
	}, nil)
}

func quitTray() { systray.Quit() }

func summary(st State) string {
	live := 0
	for _, w := range st.Workers {
		if w.Status == "live" {
			live++
		}
	}
	return fmt.Sprintf("%d running · %d queued · %d worker%s live", len(st.Running), len(st.Queue), live, plural(live))
}

// dot draws the status icon: an anti-aliased coloured circle.
func dot(c color.NRGBA) []byte {
	const size = 64
	img := image.NewNRGBA(image.Rect(0, 0, size, size))
	center, radius := size/2.0, size*0.34
	for y := 0; y < size; y++ {
		for x := 0; x < size; x++ {
			d := math.Hypot(float64(x)+0.5-center, float64(y)+0.5-center)
			if a := math.Min(1, radius-d+0.5); a > 0 {
				img.SetNRGBA(x, y, color.NRGBA{c.R, c.G, c.B, uint8(a * 255)})
			}
		}
	}
	var b bytes.Buffer
	png.Encode(&b, img)
	if runtime.GOOS == "windows" {
		return ico(b.Bytes(), size)
	}
	return b.Bytes()
}

// ico wraps a PNG in the .ico container Windows tray icons need (Windows reads PNG inside ICO).
func ico(p []byte, size int) []byte {
	b := make([]byte, 22, 22+len(p))
	binary.LittleEndian.PutUint16(b[2:], 1) // type: icon
	binary.LittleEndian.PutUint16(b[4:], 1) // one image
	b[6], b[7] = byte(size), byte(size)
	binary.LittleEndian.PutUint16(b[10:], 1)  // colour planes
	binary.LittleEndian.PutUint16(b[12:], 32) // bits per pixel
	binary.LittleEndian.PutUint32(b[14:], uint32(len(p)))
	binary.LittleEndian.PutUint32(b[18:], 22) // image data offset
	return append(b, p...)
}
