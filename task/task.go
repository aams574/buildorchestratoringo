package task

import (
	"fmt"
	"log"
	"os"
	"time"

	"context"

	"github.com/containers/podman/v6/libpod/define"
	"github.com/containers/podman/v6/pkg/bindings"
	"github.com/containers/podman/v6/pkg/bindings/containers"
	"github.com/containers/podman/v6/pkg/bindings/images"
	"github.com/containers/podman/v6/pkg/specgen"

	// "github.com/docker/docker/api/types/container"
	// "github.com/docker/docker/api/types/image"
	"github.com/docker/go-connections/nat"
	"github.com/google/uuid"
	//"github.com/moby/moby/pkg/stdcopy"
)

type Task struct {
	ID            uuid.UUID
	ContainerID   string
	Name          string
	State         State
	Image         string
	Cpu           float64
	Memory        int64
	Disk          int64
	ExposedPorts  nat.PortSet
	PortBindings  map[string]string
	RestartPolicy string
	StartTime     time.Time
	FinishTime    time.Time
	HostPorts     nat.PortMap //[]types.Port
	RestartCount  uint16
	HealthCheck   string
}

type TaskEvent struct {
	ID        uuid.UUID
	State     State
	Timestamp time.Time
	Task      Task
}

// Config struct to hold Docker container config
type Config struct {
	// Name of the task, also used as the container name
	Name string
	// AttachStdin boolean which determines if stdin should be attached
	AttachStdin bool
	// AttachStdout boolean which determines if stdout should be attached
	AttachStdout bool
	// AttachStderr boolean which determines if stderr should be attached
	AttachStderr bool
	// ExposedPorts list of ports exposed
	ExposedPorts nat.PortSet
	// Cmd to be run inside container (optional)
	Cmd []string
	// Image used to run the container
	Image string
	// Cpu
	Cpu float64
	// Memory in MiB
	Memory int64
	// Disk in GiB
	Disk int64
	// Env variables
	Env []string
	// RestartPolicy for the container ["", "always", "unless-stopped", "on-failure"]
	RestartPolicy string
}

func NewConfig(t *Task) *Config {
	return &Config{
		Name:          t.Name,
		ExposedPorts:  t.ExposedPorts,
		Image:         t.Image,
		Cpu:           t.Cpu,
		Memory:        t.Memory,
		Disk:          t.Disk,
		RestartPolicy: t.RestartPolicy,
	}
}

type Podman struct {
	Client context.Context
	Config Config
}

func NewPodman(c *Config) *Podman {
	//dc, _ := client.NewClientWithOpts(client.FromEnv)
	conn, err := bindings.NewConnectionWithIdentity(context.Background(), "ssh://root@localhost/run/podman/podman.sock", "/root/.ssh/id_ed25519", false)
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
	return &Podman{
		Client: conn,
		Config: *c,
	}
}

type DockerInspectResponse struct {
	Container *define.InspectContainerData
	Error     error
	//Status    string
}

func (d *Podman) Inspect(container string) DockerInspectResponse {
	//data := define.InspectContainerData{}
	data, err := containers.Inspect(d.Client, container, &containers.InspectOptions{})
	if err != nil {
		log.Printf("Error inspecting container %s: %v\n", container, err)
		return DockerInspectResponse{Error: err}
	}
	log.Printf("Container Status %s \n", data.State.Status)
	return DockerInspectResponse{Container: data}
}

type DockerResult struct {
	Error       error
	Action      string
	ContainerId string
	Result      string
}

func strPtr(s string) *string { return &s }
func boolPtr(b bool) *bool    { return &b }

func (d *Podman) Run() DockerResult {
	log.Printf("Attempting to start container with image %v", d.Config.Image)
	_, err := images.Pull(d.Client, d.Config.Image, &images.PullOptions{Policy: strPtr("missing")})
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}

	s := specgen.NewSpecGenerator(d.Config.Image, false)
	s.Name = d.Config.Name
	createResponse, err := containers.CreateWithSpec(d.Client, s, nil)
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}

	fmt.Println("Container created.")
	if err := containers.Start(d.Client, createResponse.ID, nil); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
	fmt.Println("Container started.")
	show := true
	err = containers.Logs(d.Client, createResponse.ID, &containers.LogOptions{Stderr: &show, Stdout: &show}, nil, nil)
	if err != nil {
		log.Printf("Error getting logs for container %s: %v\n", createResponse.ID, err)
		return DockerResult{Error: err}
	}

	//stdcopy.StdCopy(os.Stdout, os.Stderr, out)

	return DockerResult{ContainerId: createResponse.ID, Action: "start", Result: "success"}
}

func (d *Podman) Stop(id string) DockerResult {
	log.Printf("Attempting to stop container %v", id)
	err := containers.Stop(d.Client, id, &containers.StopOptions{})
	if err != nil {
		log.Printf("Error stopping container %s: %v\n", id, err)
		return DockerResult{Error: err}
	}

	_, err = containers.Remove(d.Client, id, &containers.RemoveOptions{Force: boolPtr(true)})
	if err != nil {
		log.Printf("Error removing container %s: %v\n", id, err)
		return DockerResult{Error: err}
	}

	return DockerResult{Action: "stop", Result: "success", Error: nil}
}
