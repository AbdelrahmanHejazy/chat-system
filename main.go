package main

import (
	"bufio"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
)

func main() {
	server := NewServer()
	go server.Run()

	// Handle Ctrl+C (and SIGTERM) with a clean shutdown: disconnect all
	// users and wait for every goroutine to actually finish before exiting.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("\nInterrupt received, shutting down...")
		server.Shutdown()
		fmt.Println("Goodbye!")
		os.Exit(0)
	}()

	reader := bufio.NewScanner(os.Stdin)
	var currentUser string

	printMenu()
	for reader.Scan() {
		choice := strings.TrimSpace(reader.Text())

		switch choice {
		case "1": // Create a new user
			fmt.Print("Enter new username: ")
			if !reader.Scan() {
				return
			}
			name := strings.TrimSpace(reader.Text())
			if name == "" {
				fmt.Println("Username cannot be empty.")
				break
			}
			if _, err := server.Join(name); err != nil {
				fmt.Println("Error:", err)
			} else {
				fmt.Printf("User %s created and connected.\n", name)
				if currentUser == "" {
					currentUser = name
				}
			}

		case "2": // List connected users
			users := server.ListUsers()
			if len(users) == 0 {
				fmt.Println("No users connected.")
			} else {
				fmt.Println("Connected users:")
				for _, u := range users {
					marker := ""
					if u == currentUser {
						marker = "  (active)"
					}
					fmt.Printf("  - %s%s\n", u, marker)
				}
			}

		case "3": // Select which user to act as
			users := server.ListUsers()
			if len(users) == 0 {
				fmt.Println("No users connected.")
				break
			}
			fmt.Print("Enter username to act as: ")
			if !reader.Scan() {
				return
			}
			name := strings.TrimSpace(reader.Text())
			if !server.UserExists(name) {
				fmt.Println("No such user.")
			} else {
				currentUser = name
				fmt.Printf("Active user is now %s.\n", name)
			}

		case "4": // Send a message as the active user
			if currentUser == "" {
				fmt.Println("No active user selected. Use option 3 first.")
				break
			}
			fmt.Printf("[%s] Enter message: ", currentUser)
			if !reader.Scan() {
				return
			}
			text := strings.TrimSpace(reader.Text())
			if text == "" {
				fmt.Println("Message cannot be empty.")
				break
			}
			server.SendAs(currentUser, text)
			fmt.Println("Message sent.")

		case "5": // Remove a user
			fmt.Print("Enter username to remove: ")
			if !reader.Scan() {
				return
			}
			name := strings.TrimSpace(reader.Text())
			if !server.Leave(name) {
				fmt.Println("No such user.")
			} else {
				fmt.Printf("User %s removed.\n", name)
				if name == currentUser {
					currentUser = ""
				}
			}

		case "6": // Exit
			fmt.Println("Shutting down...")
			server.Shutdown()
			fmt.Println("Goodbye!")
			return

		default:
			fmt.Println("Invalid option, please choose 1-6.")
		}

		printMenu()
	}
}

func printMenu() {
	fmt.Println()
	fmt.Println("=== Concurrent Chat System ===")
	fmt.Println("1. Create new user")
	fmt.Println("2. List connected users")
	fmt.Println("3. Select active user")
	fmt.Println("4. Send message as active user")
	fmt.Println("5. Remove a user")
	fmt.Println("6. Exit")
	fmt.Print("Choose an option: ")
}
