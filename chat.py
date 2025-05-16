#!/usr/bin/env python
import json
import os
import ssl
import sys
import threading
import time
from datetime import datetime
from typing import Dict, Optional, Set

import pika
from pika.adapters.blocking_connection import BlockingChannel
from pika.spec import Basic, BasicProperties

from config import settings


class Colors:
    """Terminal ANSI color codes"""

    HEADER = "\033[95m"
    OKBLUE = "\033[94m"
    OKCYAN = "\033[96m"
    OKGREEN = "\033[92m"
    WARNING = "\033[93m"
    FAIL = "\033[91m"
    ENDC = "\033[0m"
    BOLD = "\033[1m"
    UNDERLINE = "\033[4m"

    # Chat-specific colors
    SYSTEM = OKBLUE
    USERNAME = OKGREEN
    TIMESTAMP = OKCYAN
    MESSAGE_TEXT = ENDC
    PROMPT = OKGREEN
    ERROR = FAIL
    COMMAND_INFO = OKCYAN


class ChatClient:
    """RabbitMQ-based chat client with real-time messaging capabilities"""

    def __init__(self) -> None:
        """Initialize the chat client"""
        self.connection: Optional[pika.BlockingConnection] = None
        self.channel: Optional[BlockingChannel] = None
        self.username: Optional[str] = None
        self.active_users: Set[str] = set()
        self.queue_name: Optional[str] = None

    def color_text(self, text: str, color_code: str) -> str:
        """Apply color to text for terminal output"""
        return f"{color_code}{text}{Colors.ENDC}"

    def connect(self) -> bool:
        """Establish connection to RabbitMQ, falling back to SSL if needed"""
        try:
            # Try standard connection first
            credentials = pika.PlainCredentials(settings.USERNAME, settings.PASSWORD)
            parameters = pika.ConnectionParameters(
                host=settings.HOST,
                port=settings.PORT,
                virtual_host=settings.VIRTUAL_HOST,
                credentials=credentials,
                connection_attempts=2,
                retry_delay=3,
            )

            self.connection = pika.BlockingConnection(parameters)
            self.channel = self.connection.channel()

            print(self.color_text("Connected to RabbitMQ successfully", Colors.OKGREEN))
            return True

        except pika.exceptions.AMQPConnectionError:
            print(
                self.color_text(
                    "Regular connection failed, trying with SSL...", Colors.WARNING
                )
            )

            try:
                # Try SSL connection
                ssl_context = ssl.create_default_context()
                ssl_context.check_hostname = False
                ssl_context.verify_mode = ssl.CERT_NONE

                ssl_options = pika.SSLOptions(context=ssl_context)

                credentials = pika.PlainCredentials(
                    settings.USERNAME, settings.PASSWORD
                )
                parameters = pika.ConnectionParameters(
                    host=settings.HOST,
                    port=5671,  # SSL typically uses port 5671
                    virtual_host=settings.VIRTUAL_HOST,
                    credentials=credentials,
                    ssl_options=ssl_options,
                    connection_attempts=2,
                    retry_delay=3,
                )

                self.connection = pika.BlockingConnection(parameters)
                self.channel = self.connection.channel()

                print(
                    self.color_text(
                        "Connected to RabbitMQ with SSL successfully", Colors.OKGREEN
                    )
                )
                return True

            except Exception as error:
                print(
                    self.color_text(
                        f"SSL connection also failed: {error}", Colors.ERROR
                    )
                )
                print(self.color_text("\nPossible solutions:", Colors.WARNING))
                print("1. Check if the RabbitMQ server is running and accessible")
                print(
                    "2. Verify the hostname: try using an IP address instead of hostname"
                )
                print(
                    "3. Check if any firewall is blocking connections to port 5672/5671"
                )
                print("4. Verify your credentials")
                return False

    def setup_chat(self, username: str) -> str:
        """Configure the chat exchange and user queue"""
        if not self.channel:
            raise RuntimeError("Connection not established")

        self.username = username
        self.active_users.add(username)

        # Create exchange
        self.channel.exchange_declare(
            exchange=settings.EXCHANGE_NAME, exchange_type="topic", durable=True
        )

        # Create user queue
        result = self.channel.queue_declare(queue="", exclusive=True)
        queue_name = result.method.queue

        # Bind to all chat messages
        self.channel.queue_bind(
            exchange=settings.EXCHANGE_NAME, queue=queue_name, routing_key="chat.#"
        )

        # Announce joining
        self._publish_system_message(f"{username} has joined the chat", "chat.join")

        return queue_name

    def _publish_system_message(self, content: str, routing_key: str) -> None:
        """Send a system message to the chat"""
        if not self.channel:
            return

        message: Dict[str, str] = {
            "sender": "System",
            "content": content,
            "timestamp": datetime.now().strftime("%H:%M:%S"),
        }

        self.channel.basic_publish(
            exchange=settings.EXCHANGE_NAME,
            routing_key=routing_key,
            body=json.dumps(message),
        )

    def _message_callback(
        self,
        _: BlockingChannel,
        method: Basic.Deliver,
        __: BasicProperties,
        body: bytes,
    ) -> None:
        """Process incoming chat messages"""
        try:
            message = json.loads(body)
            sender = message.get("sender", "Unknown")
            content = message.get("content", "")
            timestamp = message.get("timestamp", "")

            # Track users
            if sender == "System":
                if "joined the chat" in content:
                    try:
                        joined_user = content.split(" has joined the chat")[0]
                        self.active_users.add(joined_user)
                    except IndexError:
                        pass
                elif "left the chat" in content:
                    try:
                        left_user = content.split(" has left the chat")[0]
                        self.active_users.discard(left_user)
                    except IndexError:
                        pass

            # Don't echo own messages unless from System
            if sender != self.username or sender == "System":
                colored_timestamp = self.color_text(f"[{timestamp}]", Colors.TIMESTAMP)

                if sender == "System":
                    colored_sender = self.color_text(
                        sender, Colors.SYSTEM + Colors.BOLD
                    )
                    colored_content = self.color_text(content, Colors.SYSTEM)
                else:
                    colored_sender = self.color_text(sender, Colors.USERNAME)
                    colored_content = self.color_text(content, Colors.MESSAGE_TEXT)

                print(f"\n{colored_timestamp} {colored_sender}: {colored_content}")
                print(self.color_text("> ", Colors.PROMPT), end="", flush=True)

        except json.JSONDecodeError:
            print(self.color_text("\nReceived invalid message format", Colors.ERROR))
            print(self.color_text("> ", Colors.PROMPT), end="", flush=True)

    def start_receiving(self, queue_name: str) -> None:
        """Begin consuming messages from the queue in a separate thread"""
        if not self.channel:
            raise RuntimeError("Connection not established")

        self.channel.basic_consume(
            queue=queue_name, on_message_callback=self._message_callback, auto_ack=True
        )

        thread = threading.Thread(target=self.channel.start_consuming)
        thread.daemon = True
        thread.start()

    def send_message(self, content: str) -> bool:
        """Send a user message to the chat"""
        if not self.channel or not self.username:
            return False

        if not content.strip():
            return False

        message = {
            "sender": self.username,
            "content": content,
            "timestamp": datetime.now().strftime("%H:%M:%S"),
        }

        try:
            self.channel.basic_publish(
                exchange=settings.EXCHANGE_NAME,
                routing_key="chat.message",
                body=json.dumps(message),
            )
            return True
        except Exception as e:
            print(self.color_text(f"\nFailed to send message: {e}", Colors.ERROR))
            print(self.color_text("> ", Colors.PROMPT), end="", flush=True)
            return False

    def announce_leaving(self) -> None:
        """Announce that the user is leaving and clean up"""
        if not self.connection or not self.channel or not self.username:
            return

        self.active_users.discard(self.username)

        try:
            self._publish_system_message(
                f"{self.username} has left the chat", "chat.leave"
            )

            # Give time for the message to be sent
            time.sleep(0.5)

            if self.connection and self.connection.is_open:
                self.connection.close()

        except Exception:
            # Ensure connection is closed even if announcement fails
            if self.connection and self.connection.is_open:
                self.connection.close()

    def display_help(self) -> None:
        """Show available commands"""
        print(self.color_text("\n--- Chat Commands ---", Colors.HEADER + Colors.BOLD))
        print(f"{self.color_text('/help', Colors.OKCYAN)} - Show this help message")
        print(f"{self.color_text('/exit', Colors.OKCYAN)} - Leave the chat")
        print(f"{self.color_text('/users', Colors.OKCYAN)} - List connected users")
        print(f"{self.color_text('/clear', Colors.OKCYAN)} - Clear the screen")
        print(self.color_text("--------------------", Colors.HEADER + Colors.BOLD))

    def display_users(self) -> None:
        """Show the list of active users"""
        print(self.color_text("\n--- Active Users ---", Colors.HEADER + Colors.BOLD))

        if not self.active_users:
            print(
                self.color_text("  No users currently detected.", Colors.COMMAND_INFO)
            )
        elif len(self.active_users) == 1 and self.username in self.active_users:
            print(
                self.color_text(
                    f"  - {self.username} (You)", Colors.USERNAME + Colors.BOLD
                )
            )
            print(
                self.color_text("  (You are the only one online.)", Colors.COMMAND_INFO)
            )
        else:
            for user in sorted(list(self.active_users)):
                if user == self.username:
                    print(
                        self.color_text(
                            f"  - {user} (You)", Colors.USERNAME + Colors.BOLD
                        )
                    )
                else:
                    print(self.color_text(f"  - {user}", Colors.USERNAME))

        print(self.color_text("--------------------", Colors.HEADER + Colors.BOLD))
        print(self.color_text("> ", Colors.PROMPT), end="", flush=True)

    @staticmethod
    def clear_screen() -> None:
        """Clear the terminal screen"""
        os.system("cls" if os.name == "nt" else "clear")

    def run(self) -> None:
        """Main chat application loop"""
        try:
            if not self.connect():
                sys.exit(1)

            # Get username
            username_input = input(
                f"{Colors.PROMPT}Enter your name: {Colors.ENDC}"
            ).strip()
            while not username_input:
                username_input = input(
                    f"{Colors.PROMPT}Name cannot be empty. Enter your name: {Colors.ENDC}"
                ).strip()

            # Setup and start
            self.queue_name = self.setup_chat(username_input)
            self.start_receiving(self.queue_name)

            # Welcome message
            print(
                self.color_text(
                    f"\nWelcome to the chat, {self.color_text(self.username, Colors.USERNAME + Colors.BOLD)}!",
                    Colors.HEADER,
                )
            )
            print("Type your messages and press Enter to send.")
            print(
                f"Type {self.color_text('/help', Colors.OKCYAN)} for available commands."
            )
            print(f"Type {self.color_text('/exit', Colors.OKCYAN)} to leave the chat.")

            # Main message loop
            while True:
                message_text = input(self.color_text("> ", Colors.PROMPT))

                if message_text.lower() == "/exit":
                    print(self.color_text("Leaving chat...", Colors.WARNING))
                    break
                elif message_text.lower() == "/help":
                    self.display_help()
                elif message_text.lower() == "/users":
                    self.display_users()
                elif message_text.lower() == "/clear":
                    self.clear_screen()
                else:
                    self.send_message(message_text)

        except KeyboardInterrupt:
            print(self.color_text("\nInterrupted. Leaving chat...", Colors.WARNING))

        finally:
            self.announce_leaving()
            print(self.color_text("Disconnected from chat. Goodbye!", Colors.WARNING))


def main() -> None:
    """Entry point for the chat application"""
    chat = ChatClient()
    chat.run()


if __name__ == "__main__":
    main()
