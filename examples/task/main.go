// A backend task observer. The durable job key comes from your business record.
// No secrets, task inputs or downloaded document contents are logged.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	orbitspace "github.com/orbitmesh-official/orbitspace-go-sdk"
	"github.com/orbitmesh-official/orbitspace-go-sdk/api"
)

func required(key string) string {
	v := os.Getenv(key)
	if v == "" {
		log.Fatalf("set %s", key)
	}
	return v
}
func run() error {
	var provider orbitspace.TokenProvider
	token := os.Getenv("ORBITSPACE_API_TOKEN")
	if token == "" {
		var err error
		provider, err = orbitspace.NewClientCredentials(orbitspace.ClientCredentialsOptions{TokenURL: required("ORBITSPACE_TOKEN_ENDPOINT"), ClientID: required("ORBITSPACE_CLIENT_ID"), ClientSecret: required("ORBITSPACE_CLIENT_SECRET"), Scope: "tasks:read tasks:write artifacts:read"})
		if err != nil {
			return err
		}
	}
	client, err := orbitspace.New(orbitspace.Options{BaseURL: os.Getenv("ORBITSPACE_API_URL"), Token: token, TokenProvider: provider, TenantID: required("ORBITSPACE_TENANT_ID"), Retries: 2})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	id := os.Getenv("ORBITSPACE_TASK_ID")
	if id == "" {
		task, err := client.Tasks.Create(ctx, api.CreateTaskRequest{WorkspaceID: orbitspace.Ptr(required("ORBITSPACE_WORKSPACE_ID")), WorkspaceAgentBindingID: orbitspace.Ptr(required("ORBITSPACE_BINDING_ID")), Input: orbitspace.Ptr(required("ORBITSPACE_INPUT")), IdempotencyKey: orbitspace.Ptr(required("ORBITSPACE_JOB_KEY"))})
		if err != nil {
			return err
		}
		if task.ID == nil {
			return fmt.Errorf("task receipt has no ID")
		}
		id = *task.ID
	}
	return client.Tasks.Observe(ctx, id, orbitspace.ObserveOptions{WatchOptions: orbitspace.WatchOptions{After: os.Getenv("ORBITSPACE_COMMITTED_CURSOR")}}, func(v orbitspace.Observation[api.Task]) error {
		fmt.Printf("task=%s state=%s observed_cursor=%s\n", id, v.State, v.Cursor)
		// Your application commits its transaction and cursor together. Do not
		// treat a printed observed cursor as a committed business acknowledgement.
		if v.State == orbitspace.StateWaitingInput {
			fmt.Println("Fetch Tasks.InputRequests; collect user input and call Tasks.ReplyInput with its latest state_version and a durable reply key.")
		}
		return nil
	})
}
func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
