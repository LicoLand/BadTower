//go:build !linux && !darwin

package main

import "errors"

func stationPeerUID(int) (int, error) {
	return 0, errors.New("station socket peer credentials unavailable on this platform")
}
