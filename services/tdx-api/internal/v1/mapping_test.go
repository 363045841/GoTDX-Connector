// 本文件校验 gotdx 周期翻译表与能力声明同源，防止声明支持但请求翻译漏键。
package v1

import "testing"

// TestPeriodDeclarationMatchesMapping 确认能力声明集合与翻译表键集合完全一致。
func TestPeriodDeclarationMatchesMapping(t *testing.T) {
	if len(v1KLinePeriods) != len(v1PeriodToCategory) {
		t.Fatalf("声明周期数 %d 与翻译表键数 %d 不一致", len(v1KLinePeriods), len(v1PeriodToCategory))
	}
	seen := make(map[string]bool, len(v1KLinePeriods))
	for _, period := range v1KLinePeriods {
		key := string(period)
		if seen[key] {
			t.Errorf("能力声明重复周期 %q", key)
		}
		seen[key] = true
		if _, ok := v1PeriodToCategory[key]; !ok {
			t.Errorf("能力声明周期 %q 没有对应 gotdx category", key)
		}
	}
	if len(seen) != len(v1PeriodToCategory) {
		t.Fatalf("能力声明只覆盖了翻译表的部分周期")
	}
}
