package logger

import "sync"

/**
 * @Author linya.jj
 * @Date 2023/3/22 14:30
 */

type ILogger interface {
	Debugf(format string, args ...interface{})

	Infof(format string, args ...interface{})

	Warningf(format string, args ...interface{})

	Errorf(format string, args ...interface{})

	Fatalf(format string, args ...interface{})
}

var (
	sdkLogger   ILogger
	loggerMutex sync.RWMutex
)

func SetLogger(customLogger ILogger) {
	loggerMutex.Lock()
	defer loggerMutex.Unlock()
	sdkLogger = customLogger
}

func GetLogger() ILogger {
	loggerMutex.RLock()
	current := sdkLogger
	loggerMutex.RUnlock()
	if current == nil {
		return &doNothingLogger{}
	}
	return current
}

type doNothingLogger struct {
}

func (l *doNothingLogger) Debugf(format string, args ...interface{}) {

}

func (l *doNothingLogger) Infof(format string, args ...interface{}) {

}

func (l *doNothingLogger) Warningf(format string, args ...interface{}) {

}

func (l *doNothingLogger) Errorf(format string, args ...interface{}) {

}

func (l *doNothingLogger) Fatalf(format string, args ...interface{}) {

}
