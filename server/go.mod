module org.agty.multitunnel/server

go 1.22.2

require (
	golang.org/x/net v0.35.0
	google.golang.org/protobuf v1.36.6
	org.agty.multitunnel v0.0.0
)

require golang.org/x/text v0.22.0 // indirect

replace org.agty.multitunnel => ../shared
