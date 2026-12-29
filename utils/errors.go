package utils

import (
	"errors"
	"io"
	"net/http"
)

/**
 * @Author linya.jj
 * @Date 2023/3/31 09:51
 */

// 把http response的内容转换成error对象
func ErrorFromHttpResponseBody(resp *http.Response) error {
	if resp == nil {
		return errors.New("HttpResponseNil")
	}

	responseBody, err := io.ReadAll(resp.Body)
	closeErr := resp.Body.Close()
	if err != nil {
		return err
	}

	if len(responseBody) == 0 {
		if closeErr != nil {
			return closeErr
		}
		return errors.New(resp.Status)
	}
	return errors.New(string(responseBody))
}
