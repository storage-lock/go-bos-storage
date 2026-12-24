package bos_storage

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"github.com/baidubce/bce-sdk-go/bce"
	"github.com/baidubce/bce-sdk-go/services/bos"
	"github.com/storage-lock/go-storage"
)

// BOSConnectionManager 管理 BOS 客户端连接
type BOSConnectionManager struct {
	AccessKeyID     string
	SecretAccessKey string
	Endpoint        string
	BucketName      string

	presetClient *bos.Client

	initMu      sync.Mutex
	initialized bool
	client      *bos.Client
}

var _ storage.ConnectionManager[*bos.Client] = &BOSConnectionManager{}

// NewBOSConnectionManagerFromConfig 从配置创建
// bosNewClient 默认创建真实客户端，测试可替换。
var bosNewClient = bos.NewClient

func NewBOSConnectionManagerFromConfig(accessKeyID, secretAccessKey, endpoint, bucketName string) *BOSConnectionManager {
	return &BOSConnectionManager{
		AccessKeyID:     accessKeyID,
		SecretAccessKey: secretAccessKey,
		Endpoint:        endpoint,
		BucketName:      bucketName,
	}
}

// NewBOSConnectionManagerFromClient 从已有客户端创建
func NewBOSConnectionManagerFromClient(client *bos.Client) *BOSConnectionManager {
	return &BOSConnectionManager{
		presetClient: client,
		initialized:  true,
		client:       client,
	}
}

func (x *BOSConnectionManager) Name() string {
	return "bos-connection-manager"
}

func (x *BOSConnectionManager) Take(ctx context.Context) (*bos.Client, error) {
	x.initMu.Lock()
	defer x.initMu.Unlock()

	if x.initialized {
		return x.client, nil
	}

	client, err := bosNewClient(x.AccessKeyID, x.SecretAccessKey, x.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("failed to create BOS client: %w", err)
	}

	x.client = client
	x.initialized = true
	return x.client, nil
}

func (x *BOSConnectionManager) Return(ctx context.Context, connection *bos.Client) error {
	return nil
}

func (x *BOSConnectionManager) Shutdown(ctx context.Context) error {
	x.initMu.Lock()
	defer x.initMu.Unlock()
	x.client = nil
	x.initialized = false
	return nil
}

// objectKey 返回 BOS 对象 key
func (x *BOSConnectionManager) objectKey(lockId string, keyPrefix string) string {
	return fmt.Sprintf("%s/lock/%s", keyPrefix, lockId)
}

// isBosPreconditionError 检查是否为前置条件失败。
//
// 先用 BOS SDK 的类型化服务端错误（Code / StatusCode）判定；修复前靠字符串匹配，
// 宽泛的 "condition" 子串会把真实故障翻译成 ErrVersionMiss，上层无限重试而掩盖故障。
func isBosPreconditionError(err error) bool {
	if err == nil {
		return false
	}
	var svc *bce.BceServiceError
	if errors.As(err, &svc) {
		return svc.Code == bce.EPRECONDITION_FAILED ||
			svc.StatusCode == http.StatusPreconditionFailed ||
			svc.StatusCode == http.StatusConflict
	}
	errStr := err.Error()
	return strings.Contains(errStr, "PreconditionFailed") ||
		strings.Contains(errStr, "412")
}

// isBosNotFoundError 检查是否为对象不存在。
// 修复前匹配裸 "404"：网关/代理返回的 404 页面会被当成"记录不存在"，
// 上层据此认为锁是空的并去抢占，破坏互斥性。
func isBosNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	var svc *bce.BceServiceError
	if errors.As(err, &svc) {
		return svc.Code == "NoSuchKey" || svc.StatusCode == http.StatusNotFound
	}
	errStr := err.Error()
	return strings.Contains(errStr, "NoSuchKey") ||
		strings.Contains(errStr, "does not exist")
}
