package ccm

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const maxLogTailBytes = 16 * 1024

// ccmConfigDir returns the directory where ccm stores its clusters.
func ccmConfigDir() string {
	if dir := os.Getenv("CCM_CONFIG_DIR"); dir != "" {
		return dir
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".ccm")
}

// withNodeLogs returns err with the tail of every node log file of the given cluster appended to its message.
// ccm swallows the reason why a node failed to start, it can only be found in the node logs.
func withNodeLogs(clusterName string, err error) error {
	if err == nil {
		return nil
	}

	dir := ccmConfigDir()
	if dir == "" {
		return err
	}

	logFiles, globErr := filepath.Glob(filepath.Join(dir, clusterName, "node*", "logs", "*"))
	if globErr != nil || len(logFiles) == 0 {
		return fmt.Errorf("%w\nNo node logs found in %v", err, filepath.Join(dir, clusterName))
	}

	var sb strings.Builder
	sb.WriteString(err.Error())
	for _, logFile := range logFiles {
		sb.WriteString(fmt.Sprintf("\n===== %v (last %d bytes) =====\n", logFile, maxLogTailBytes))
		sb.WriteString(tailFile(logFile))
	}
	return fmt.Errorf("%s", sb.String())
}

func tailFile(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Sprintf("<unable to open: %v>", err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return fmt.Sprintf("<unable to stat: %v>", err)
	}
	if info.IsDir() {
		return "<directory>"
	}

	offset := info.Size() - maxLogTailBytes
	if offset < 0 {
		offset = 0
	}
	buf := make([]byte, info.Size()-offset)
	n, err := f.ReadAt(buf, offset)
	if err != nil && n == 0 && info.Size() > 0 {
		return fmt.Sprintf("<unable to read: %v>", err)
	}
	return string(buf[:n])
}
