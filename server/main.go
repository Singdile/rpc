package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"server/proto"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type server struct {
	proto.UnimplementedGreeterServer
}

func (s *server) SayHello(ctx context.Context, in *proto.HelloRequest) (*proto.HelloResponse, error) {
	// 通过 defer 中设置 trailer 来传递给客户端 metadata
	defer func() {
		trailer := metadata.Pairs("timestamp", strconv.Itoa(int(time.Now().Unix())))
		grpc.SetTrailer(ctx, trailer)
	}()

	// 创建和发送 header (元数据)
	md := metadata.New(map[string]string{"location": "BeiJing"})
	grpc.SetHeader(ctx, md)

	// 接收 客户端传递的metadata
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, errors.New("failed to get hello metadata from client")
	}
	var meta_data string
	if v, ok := md["key1"]; ok {
		if len(v) >= 1 {
			meta_data = v[0]
		}
	}

	return &proto.HelloResponse{
		Reply: "Hello :" + in.Name + " with metadata " + meta_data,
	}, nil
}

func (s *server) LotsofReplies(in *proto.HelloRequest, srv proto.Greeter_LotsofRepliesServer) error {
	words := []string{
		"你好",
		"hello",
		"こんにちは",
		"안녕하세요",
	}

	for _, word := range words {
		data := &proto.HelloResponse{
			Reply: word + in.GetName(),
		}

		// 使用 send 方法返回多个数据
		if err := srv.Send(data); err != nil {
			return err
		}
	}

	return nil
}

// 接受客户端流式输入，返回单一的响应
// 对多个人同时greet
func (s *server) LotsofGreetings(stream proto.Greeter_LotsofGreetingsServer) error {
	// 接受多次的输入
	all := &proto.HelloResponse{
		Reply: "hello ",
	}

	for {
		requset, err := stream.Recv()
		if err == io.EOF { // 接受完了，返回
			return stream.SendAndClose(all)
		}

		if err != nil {
			return err
		}

		// 拼接名字
		all.Reply = all.Reply + " " + requset.GetName()
	}
}

// BidHello 接收客户端的流式数据，返回流式响应数据给客户端
func (s *server) BidHello(stream proto.Greeter_BidHelloServer) error {
	for {
		// 接收用户数据
		req, err := stream.Recv()
		if err == io.EOF { // 接受数据结束
			return nil
		}

		if err != nil {
			return err
		}

		reply := modify(req.GetName()) // 对收到的数据进行处理

		// 返回流式响应
		err = stream.Send(&proto.HelloResponse{
			Reply: reply,
		})
		if err != nil {
			return err
		}
	}
}

// modify 对接收到的流式客户端数据进行处理
func modify(s string) string {
	s = strings.ReplaceAll(s, "吗", "")
	s = strings.ReplaceAll(s, "吧", "")
	s = strings.ReplaceAll(s, "你", "我")
	s = strings.ReplaceAll(s, "？", "!")
	s = strings.ReplaceAll(s, "?", "!")
	return s
}

// unaryInterceptor 一元拦截器，检查metadata数据中是否有认证元数据
func unaryInterceptor(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
	// 只对 SayHello 做认证检查
	if info.FullMethod != "/proto.Greeter/SayHello" {
		return handler(ctx, req)
	}

	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "missing metadata")
	}

	if !validateAuth(md["authorization"]) {
		return nil, status.Errorf(codes.Unauthenticated, "invalid token")
	}

	m, err := handler(ctx, req)
	if err != nil {
		fmt.Printf("rpc call failed, err: %v\n", err)
	}
	return m, err
}

// 检查 authorization 是否有效
// Client 通过 oauth 发送的是 "Bearer <token>"，所以比较时去掉 "Bearer " 前缀
func validateAuth(vals []string) bool {
	if len(vals) == 0 {
		return false
	}
	return vals[0] == "Bearer secret-token-content"
}

var port = flag.String("port", "8083", "port for server to run")

func main() {
	flag.Parse()
	// 加载服务器证书和私钥
	cert, err := tls.LoadX509KeyPair("certs/server.crt", "certs/server.key")
	if err != nil {
		log.Fatalf("failed to load credentials:%v", err)
	}

	// 创建grpc服务器
	s := grpc.NewServer()                     //grpc对象
	proto.RegisterGreeterServer(s, &server{}) //注册服务

	// grpc gateway
	gwmux := runtime.NewServeMux()
	proto.RegisterGreeterHandlerServer(context.Background(), gwmux, &server{}) //注册处理函数到gwmux

	//多路复用
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 && strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
			s.ServeHTTP(w, r) // gRPC 请求 → gRPC server
			return
		}
		gwmux.ServeHTTP(w, r) // 其他请求 → REST gateway
	})

	// 统一端口启动服务
	ls, err := tls.Listen("tcp", ":"+*port, &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"h2", "http/1.1"},
	})
	if err != nil {
		log.Fatalf("failed to listen on :%s: %v", *port, err)
	}
	log.Println("serving grpc+rest on :" + *port)
	http.Serve(ls, mux)
}
