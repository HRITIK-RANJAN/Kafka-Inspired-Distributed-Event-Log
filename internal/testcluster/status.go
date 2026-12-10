package testcluster

import (
	"time"

	"kafkalog/internal/proto"
	"kafkalog/internal/rpc"
)

func callStatus(addr string, out *struct{ Role string }) error {
	var st proto.MetaStatus
	if err := rpc.CallT(addr, "/meta/status", 500*time.Millisecond, &proto.Empty{}, &st); err != nil {
		return err
	}
	out.Role = st.Role
	return nil
}

// BrokerStatus asks broker id for its replicas.
func (c *Cluster) BrokerStatus(id int) (proto.BrokerStatus, error) {
	var st proto.BrokerStatus
	err := rpc.CallT(c.Addrs[id], "/status", time.Second, &proto.BrokerStatusReq{}, &st)
	return st, err
}
