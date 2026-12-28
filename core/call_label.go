package core

import "fmt"

// CallLabel formats history metadata only. Missing outcomes are never inferred from duration.
func CallLabel(kind, outcome string, seconds int64) string {
	label := "Звонок"
	switch kind {
	case "AUDIO":
		label = "Аудиозвонок"
	case "VIDEO":
		label = "Видеозвонок"
	}
	switch outcome {
	case "MISSED":
		return label + " · пропущен"
	case "REJECTED":
		return label + " · отклонён"
	case "CANCELED", "CANCELLED":
		return label + " · отменён"
	case "BUSY", "BUSDY":
		return label + " · занято"
	case "FAILED":
		return label + " · не состоялся"
	}
	if seconds >= 3600 {
		return fmt.Sprintf("%s · %d:%02d:%02d", label, seconds/3600, seconds/60%60, seconds%60)
	}
	if seconds > 0 {
		return fmt.Sprintf("%s · %d:%02d", label, seconds/60, seconds%60)
	}
	return label
}
