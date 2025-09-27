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
        # Separate connections for publishing and consuming to avoid cross-thread issues.
        self.publish_connection: Optional[pika.BlockingConnection] = None
        self.publish_channel: Optional[BlockingChannel] = None
        self.consume_connection: Optional[pika.BlockingConnection] = None
        self.consume_channel: Optional[BlockingChannel] = None
        self.consumer_thread: Optional[threading.Thread] = None

        self.username: Optional[str] = None
        self.active_users: Set[str] = set()
        self.active_users_lock = threading.Lock()
        self.queue_name: Optional[str] = None

    def color_text(self, text: str, color_code: str) -> str:
        """Apply color to text for terminal output"""
        return f"{color_code}{text}{Colors.ENDC}"

    def _build_connection_parameters(self) -> pika.ConnectionParameters:
        """Create connection parameters using configuration with optional SSL/TLS."""
        credentials = pika.PlainCredentials(settings.USERNAME, settings.PASSWORD)

        ssl_options = None
        if settings.USE_SSL:
            context = ssl.create_default_context(
                cafile=settings.SSL_CA_CERT if settings.SSL_CA_CERT else None
            )

            if not settings.SSL_VERIFY:
                context.check_hostname = False
                context.verify_mode = ssl.CERT_NONE

            if settings.SSL_CLIENT_CERT and settings.SSL_CLIENT_KEY:
                try:
                    context.load_cert_chain(
                        certfile=settings.SSL_CLIENT_CERT, keyfile=settings.SSL_CLIENT_KEY
                    )
                except Exception:
                    # Fail open to allow non-mTLS if certs are invalid/missing.
                    pass

            ssl_options = pika.SSLOptions(
                context=context,
                server_hostname=(settings.HOST if settings.SSL_VERIFY else None),
            )

        return pika.ConnectionParameters(
            host=settings.HOST,
            port=(5671 if settings.USE_SSL else settings.PORT),
            virtual_host=settings.VIRTUAL_HOST,
            credentials=credentials,
            ssl_options=ssl_options,
            connection_attempts=settings.CONNECTION_ATTEMPTS,
            retry_delay=settings.RETRY_DELAY,
            heartbeat=settings.HEARTBEAT,
            blocked_connection_timeout=settings.BLOCKED_CONNECTION_TIMEOUT,
        )

    def connect(self) -> bool:
        """Establish the publishing connection to RabbitMQ using configured security."""
        try:
            parameters = self._build_connection_parameters()
            self.publish_connection = pika.BlockingConnection(parameters)
            self.publish_channel = self.publish_connection.channel()

            mode = "SSL/TLS" if settings.USE_SSL else "plain TCP"
            print(self.color_text(f"Connected to RabbitMQ ({mode})", Colors.OKGREEN))
            return True
        except Exception as error:
            print(self.color_text(f"Connection failed: {error}", Colors.ERROR))
            print(self.color_text("\nPossible solutions:", Colors.WARNING))
            print("1. Ensure RabbitMQ is running and reachable")
            print("2. Verify hostname or try using the server's IP address")
            print("3. Check firewall rules for ports 5672/5671")
            print("4. Verify your username/password and virtual host")
            print("5. If using TLS, confirm CA/cert paths and set CHAT_SSL_VERIFY appropriately")
            return False

    def setup_chat(self, username: str) -> None:
        """Configure the chat exchange and announce presence.

        The exclusive queue will be created on the consumer connection/thread.
        """
        if not self.publish_channel:
            raise RuntimeError("Connection not established")

        self.username = username
        with self.active_users_lock:
            self.active_users.add(username)

        # Ensure exchange exists for publishers.
        self.publish_channel.exchange_declare(
            exchange=settings.EXCHANGE_NAME, exchange_type="topic", durable=True
        )

        # Announce joining
        self._publish_system_message(f"{username} has joined the chat", "chat.join")

    def _publish_system_message(self, content: str, routing_key: str) -> None:
        """Send a system message to the chat"""
        if not self.publish_channel:
            return

        message: Dict[str, str] = {
            "sender": "System",
            "content": content,
            "timestamp": datetime.now().strftime("%H:%M:%S"),
        }

        self.publish_channel.basic_publish(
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
                        with self.active_users_lock:
                            self.active_users.add(joined_user)
                    except IndexError:
                        pass
                elif "left the chat" in content:
                    try:
                        left_user = content.split(" has left the chat")[0]
                        with self.active_users_lock:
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

    def start_receiving(self) -> None:
        """Create a dedicated consumer connection and start consuming in a thread."""
        if self.consumer_thread and self.consumer_thread.is_alive():
            return

        def _consume() -> None:
            try:
                parameters = self._build_connection_parameters()
                self.consume_connection = pika.BlockingConnection(parameters)
                self.consume_channel = self.consume_connection.channel()

                # Ensure exchange exists for consumers as well.
                self.consume_channel.exchange_declare(
                    exchange=settings.EXCHANGE_NAME,
                    exchange_type="topic",
                    durable=True,
                )

                result = self.consume_channel.queue_declare(queue="", exclusive=True)
                self.queue_name = result.method.queue

                self.consume_channel.queue_bind(
                    exchange=settings.EXCHANGE_NAME,
                    queue=self.queue_name,
                    routing_key="chat.#",
                )

                self.consume_channel.basic_consume(
                    queue=self.queue_name,
                    on_message_callback=self._message_callback,
                    auto_ack=True,
                )

                self.consume_channel.start_consuming()
            except Exception as e:
                print(self.color_text(f"Consumer stopped: {e}", Colors.ERROR))
            finally:
                try:
                    if self.consume_connection and self.consume_connection.is_open:
                        self.consume_connection.close()
                except Exception:
                    pass

        self.consumer_thread = threading.Thread(target=_consume, daemon=True)
        self.consumer_thread.start()

    def stop_receiving(self) -> None:
        """Stop the consumer thread gracefully."""
        if self.consume_connection and self.consume_channel:
            try:
                self.consume_connection.add_callback_threadsafe(
                    lambda: self.consume_channel.stop_consuming()
                )
            except Exception:
                pass
        if self.consumer_thread and self.consumer_thread.is_alive():
            self.consumer_thread.join(timeout=5)

    def send_message(self, content: str) -> bool:
        """Send a user message to the chat"""
        if not self.publish_channel or not self.username:
            return False

        if not content.strip():
            return False

        message = {
            "sender": self.username,
            "content": content,
            "timestamp": datetime.now().strftime("%H:%M:%S"),
        }

        try:
            self.publish_channel.basic_publish(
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
        if not self.username:
            return

        with self.active_users_lock:
            self.active_users.discard(self.username)

        try:
            # Announce departure before closing publish connection
            self._publish_system_message(f"{self.username} has left the chat", "chat.leave")

            # Give time for the message to be sent
            time.sleep(0.3)

            # Stop consumer thread and close consumer connection
            self.stop_receiving()

            # Close publisher connection last
            if self.publish_connection and self.publish_connection.is_open:
                self.publish_connection.close()

        except Exception:
            # Ensure connections are closed even if announcement fails
            try:
                self.stop_receiving()
            except Exception:
                pass
            if self.publish_connection and self.publish_connection.is_open:
                self.publish_connection.close()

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

        with self.active_users_lock:
            users_snapshot = set(self.active_users)

        if not users_snapshot:
            print(
                self.color_text("  No users currently detected.", Colors.COMMAND_INFO)
            )
        elif len(users_snapshot) == 1 and self.username in users_snapshot:
            print(
                self.color_text(
                    f"  - {self.username} (You)", Colors.USERNAME + Colors.BOLD
                )
            )
            print(
                self.color_text("  (You are the only one online.)", Colors.COMMAND_INFO)
            )
        else:
            for user in sorted(list(users_snapshot)):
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
            self.setup_chat(username_input)
            self.start_receiving()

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
