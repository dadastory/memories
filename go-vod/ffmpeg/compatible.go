package ffmpeg

import (
	"fmt"
	"strconv"
)

// CompatibleArgs emits progressive WebM for native playback when MP4 codecs
// are unavailable. Pipe output keeps disk use independent of media duration.
func CompatibleArgs(s Spec) []string {
	args := []string{"-hide_banner", "-loglevel", "error", "-nostdin"}
	if s.InputFormats != "" {
		args = append(args, "-format_whitelist", s.InputFormats, "-protocol_whitelist", "http,https,tls,tcp")
	}
	args = append(args, remoteInputArgs(s.Headers)...)
	args = append(args, "-threads", strconv.Itoa(s.Threads), "-filter_threads", strconv.Itoa(s.Threads), "-i", s.Input)
	args = append(args, "-threads", strconv.Itoa(s.Threads), "-sn", "-dn", "-map_metadata", "-1", "-map_chapters", "-1")
	if s.AudioOnly {
		args = append(args, "-vn", "-map", "0:a:0")
	} else {
		bitrate := strconv.Itoa(s.VideoBitrateKbps) + "k"
		filter := fmt.Sprintf("scale=%d:%d:force_original_aspect_ratio=decrease:force_divisible_by=2", s.Width, s.Height)
		args = append(args, "-map", "0:V:0", "-map", "0:a:0?", "-vf", filter,
			"-c:v", "libvpx-vp9", "-pix_fmt", "yuv420p", "-deadline", "realtime", "-cpu-used", "5",
			"-b:v", bitrate, "-maxrate", bitrate, "-bufsize", bitrate)
	}
	return append(args, "-c:a", "libopus", "-ac", "2", "-b:a", strconv.Itoa(s.AudioBitrateKbps)+"k",
		"-cluster_time_limit", "1000", "-f", "webm", "pipe:1")
}
