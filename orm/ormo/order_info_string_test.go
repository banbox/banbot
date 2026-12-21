package ormo

import "testing"

func TestGetInfoReadsNumericStrings(t *testing.T) {
	od := &InOutOrder{IOrder: &IOrder{}}
	od.SetInfo("a", "1.5")
	od.SetInfo("b", " 7 ")
	od.SetInfo("c", "x")
	od.SetInfo("d", 2.5)
	if od.GetInfoFloat64("a") != 1.5 || od.GetInfoFloat64("b") != 7 || od.GetInfoFloat64("c") != 0 || od.GetInfoFloat64("d") != 2.5 {
		t.Fatalf("float: %v %v %v %v", od.GetInfoFloat64("a"), od.GetInfoFloat64("b"), od.GetInfoFloat64("c"), od.GetInfoFloat64("d"))
	}
	if od.GetInfoInt64("b") != 7 || od.GetInfoInt64("a") != 1 || od.GetInfoInt64("c") != 0 {
		t.Fatalf("int: %v %v %v", od.GetInfoInt64("b"), od.GetInfoInt64("a"), od.GetInfoInt64("c"))
	}
}
