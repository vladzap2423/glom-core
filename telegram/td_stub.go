//go:build !cgo || (!darwin && !linux && !windows)

package telegram

func openNativeTD(string) tdClient { return nil }
