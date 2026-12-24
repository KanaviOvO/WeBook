package main

import (
	"errors"
	"fmt"
	"strconv"
)

// runDevToken 仅供旧课程的本地测试脚本使用；实际用户通过 /users/login 登录。
func runDevToken(id string) error {
	uid, err := strconv.ParseInt(id, 10, 64)
	if err != nil || uid <= 0 {
		return errors.New("dev-token expects a positive user ID")
	}
	key, err := readJWTKey()
	if err != nil {
		return err
	}
	token, err := NewJWTAuth(key, nil).issueToken(uid)
	if err != nil {
		return err
	}
	fmt.Println(token)
	return nil
}
