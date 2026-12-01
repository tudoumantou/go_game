// pkg/metrics/pprof_test.go —— pprof 开关与采样率注入测试
package metrics

import (
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestConfigureProfilingOff 未开启时不动采样率、不认为 pprof 已开。
func TestConfigureProfilingOff(t *testing.T) {
	t.Setenv("PPROF_ENABLE", "")
	before := runtime.SetMutexProfileFraction(-1) // -1 = 只读当前值
	ConfigureProfiling(false, 0, 0)
	require.False(t, pprofEnabled())
	require.Equal(t, before, runtime.SetMutexProfileFraction(-1),
		"关闭时不应改动 mutex 采样率")
}

// TestConfigureProfilingOn 开启时 pprof 生效，且采样率为 0 的字段取默认 1。
func TestConfigureProfilingOn(t *testing.T) {
	t.Setenv("PPROF_ENABLE", "")
	ConfigureProfiling(true, 0, 0)
	require.True(t, pprofEnabled())
	require.Equal(t, 1, runtime.SetMutexProfileFraction(-1),
		"默认应取全采样 1，否则 /debug/pprof/mutex 是空的")

	// 显式采样率要被尊重（不再是默认的 1）
	ConfigureProfiling(true, 0, 50)
	require.Equal(t, 50, runtime.SetMutexProfileFraction(-1))
	// 测完复位，避免污染同包其他测试
	ConfigureProfiling(false, 0, 0)
}

// TestPPROFEnvOverridesConfig 环境变量 PPROF_ENABLE=1 能覆盖配置的 false。
// 这是线上排障的关键路径：改配置要走发布，改环境变量只需重启时带上。
func TestPPROFEnvOverridesConfig(t *testing.T) {
	t.Setenv("PPROF_ENABLE", "1")
	ConfigureProfiling(false, 0, 0)
	require.True(t, pprofEnabled(), "PPROF_ENABLE=1 应覆盖 pprof_enable=false")
	require.Equal(t, 1, runtime.SetMutexProfileFraction(-1))
	t.Setenv("PPROF_ENABLE", "")
	ConfigureProfiling(false, 0, 0)
}
