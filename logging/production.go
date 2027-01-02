//go:build !dev
// +build !dev

package logging

func init() {
	isDevelopment = false
}
