package main

import "google.golang.org/grpc/resolver"

// 自定义name resolver

const (
	myScheme   = "singdile"
	myEndPoint = "resolver.singdile.space"
)

var addrs = []string{"127.0.0.1:8972", "127.0.0.1:8973"}

// staticResolver 自定义的name resolver,实现 Resolver 接口
type staticResolver struct {
	target     resolver.Target
	cc         resolver.ClientConn
	addrsStore map[string][]string
}

// ResolveNow 从名称解析器中获取服务端地址列表，并上传给grpc
func (r *staticResolver) ResolveNow(opts resolver.ResolveNowOptions) {
	addrstrs := r.addrsStore[r.target.Endpoint()]       // 从 r.addrsStore 中获取服务端信息
	addrList := make([]resolver.Address, len(addrstrs)) // resolver 表示客户可以连接的服务端地址
	for i, s := range addrstrs {
		addrList[i] = resolver.Address{Addr: s}
	}
	r.cc.UpdateState(resolver.State{Addresses: addrList}) // 将IP列表上报给gRPC
}
func (r *staticResolver) Close() {}

// staticBuilder
type staticBuilder struct{}

// Build 用于初始化staticResolver 实例
func (*staticBuilder) Build(target resolver.Target, cc resolver.ClientConn, opts resolver.BuildOptions) (resolver.Resolver, error) {
	r := &staticResolver{
		target: target,
		cc:     cc,
		addrsStore: map[string][]string{
			myEndPoint: addrs,
		},
	}
	r.ResolveNow(resolver.ResolveNowOptions{})
	return r, nil

}

// Scheme 对应的staticResolver 的scheme
func (*staticBuilder) Scheme() string {
	return myScheme
}

// init 注册builder
func init() {
	resolver.Register(&staticBuilder{})
}
