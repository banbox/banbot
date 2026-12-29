package sysx

import "testing"

func TestPrefersChinese(t *testing.T) {
	for _, tc := range []struct {
		env   map[string]string
		apple string
		want  bool
	}{
		{env: map[string]string{"LANG": "zh_CN.UTF-8"}, want: true},
		{env: map[string]string{"LC_ALL": "zh_TW.UTF-8", "LANG": "en_US.UTF-8"}, want: true},
		{env: map[string]string{"LC_MESSAGES": "zh_CN.UTF-8", "LANG": "en_US.UTF-8"}, want: true},
		{env: map[string]string{"LC_ALL": "en_US.UTF-8", "LANG": "zh_CN.UTF-8"}, apple: "zh-hans-cn", want: false},
		{env: map[string]string{"LANG": "en_US.UTF-8"}, apple: "zh-hans-cn", want: true},
		{env: map[string]string{"LC_ALL": "C", "LANG": "zh_CN.UTF-8"}, want: true},
		{env: map[string]string{}, apple: "zh-hans-cn", want: true},
		{env: map[string]string{"LANG": "en_US.UTF-8"}, apple: "en-us", want: false},
		{env: map[string]string{}, want: false},
	} {
		got := prefersChinese(func(key string) string { return tc.env[key] }, func() string { return tc.apple })
		if got != tc.want {
			t.Errorf("env %v, apple %q: got %v", tc.env, tc.apple, got)
		}
	}
}
