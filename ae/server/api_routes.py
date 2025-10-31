import asyncio
import json
import logging
import os
import uuid
from queue import Empty
from queue import Queue
from typing import Any

import uvicorn
from fastapi import FastAPI
from fastapi import Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from pydantic import Field
from typing import List, Dict, Any, Optional, Union, Callable

import ae.core.playwright_manager as browserManager
from ae.config import SOURCE_LOG_FOLDER_PATH
from ae.core.agents_llm_config import AgentsLLMConfig
from ae.core.autogen_wrapper import AutogenWrapper
from ae.utils.formatting_helper import is_terminating_message
from ae.utils.ui_messagetype import MessageType

browser_manager = browserManager.PlaywrightManager(headless=False)

APP_VERSION = "1.0.0"
APP_NAME = "Agent-E Web API"
API_PREFIX = "/api"
IS_DEBUG = False
HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", 8080))
WORKERS = 1

container_id = os.getenv("CONTAINER_ID", "")

# Configure logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger("uvicorn")


class CommandQueryModel(BaseModel):
    command: str = Field(..., description="The command related to web navigation to execute.")  # Required field with description
    llm_config: dict[str,Any] | None = Field(None, description="The LLM configuration string to use for the agents.")
    planner_max_chat_round: int = Field(50, description="The maximum number of chat rounds for the planner.")
    browser_nav_max_chat_round: int = Field(10, description="The maximum number of chat rounds for the browser navigation agent.")
    clientid: str | None = Field(None, description="Client identifier, optional")
    request_originator: str | None = Field(None, description="Optional id of the request originator")


class PlanTaskRequest(BaseModel):
    task_id: str = Field(..., description="Unique identifier for the task")
    command: str = Field(..., description="The command related to web navigation to plan")
    llm_config: dict[str,Any] | None = Field(None, description="The LLM configuration string to use for the agents.")
    planner_max_chat_round: int = Field(50, description="The maximum number of chat rounds for the planner.")
    web_agent_id: str = Field("agent-e-001", description="Agent identifier")
    recording: str | None = Field(None, description="Optional recording data")


class SelectorModel(BaseModel):
    type: str = Field(..., description="Selector type")
    attribute: Optional[str] = Field(None, description="Attribute name for attributeValueSelector")
    value: str = Field(..., description="Selector value")
    case_sensitive: Optional[bool] = Field(None, description="Case sensitivity for text selectors")


class ActionModel(BaseModel):
    type: str = Field(..., description="Action type")
    url: Optional[str] = Field(None, description="URL for NavigateAction")
    go_back: Optional[bool] = Field(None, description="Go back for NavigateAction")
    go_forward: Optional[bool] = Field(None, description="Go forward for NavigateAction")
    text: Optional[str] = Field(None, description="Text for TypeAction")
    selector: Optional[SelectorModel] = Field(None, description="Element selector")
    x: Optional[int] = Field(None, description="X coordinate")
    y: Optional[int] = Field(None, description="Y coordinate")
    time_seconds: Optional[float] = Field(None, description="Time in seconds for WaitAction")
    timeout_seconds: Optional[float] = Field(None, description="Timeout for WaitAction")
    timeout_ms: Optional[int] = Field(None, description="Timeout in milliseconds")
    keys: Optional[str] = Field(None, description="Keys for keyboard actions")
    duration_ms: Optional[int] = Field(None, description="Duration in milliseconds")
    release: Optional[bool] = Field(None, description="Release key for HoldKeyAction")
    down: Optional[bool] = Field(None, description="Scroll down")
    up: Optional[bool] = Field(None, description="Scroll up")
    value: Optional[Union[str, int]] = Field(None, description="Scroll value or other values")
    steps: Optional[int] = Field(None, description="Number of steps for mouse actions")
    sourceSelector: Optional[str] = Field(None, description="Source selector for drag actions")
    targetSelector: Optional[Union[str, SelectorModel]] = Field(None, description="Target selector for drag actions")
    file_path: Optional[str] = Field(None, description="File path for ScreenshotAction")
    full_page: Optional[bool] = Field(None, description="Full page screenshot")
    text_to_assert: Optional[str] = Field(None, description="Text to assert")


class PlanTaskResponse(BaseModel):
    task_id: str = Field(..., description="Task identifier")
    actions: List[ActionModel] = Field(..., description="List of planned actions")
    web_agent_id: str = Field(..., description="Agent identifier")
    recording: Optional[str] = Field(None, description="Optional recording data")
    error: Optional[str] = Field(None, description="Error message if any")


class ExecuteTaskResponse(BaseModel):
    transaction_id: str = Field(..., description="Transaction identifier")
    request_originator: Optional[str] = Field(None, description="Request originator")
    container_id: str = Field(..., description="Container identifier")
    status: str = Field(..., description="Task status: completed, error, or cancelled")
    notifications: List[dict] = Field(default_factory=list, description="All notifications during execution")
    actions: List[dict] = Field(default_factory=list, description="All actions executed")
    error: Optional[str] = Field(None, description="Error message if any")
    final_url: Optional[str] = Field(None, description="Final URL after task completion")


def get_app() -> FastAPI:
    """Starts the Application"""
    fast_app = FastAPI(title=APP_NAME, version=APP_VERSION, debug=IS_DEBUG)

    fast_app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True, allow_methods=["*"], allow_headers=["*"])

    return fast_app


app = get_app()


@app.on_event("startup")  # type: ignore
async def startup_event():
    """
    Startup event handler to initialize browser manager asynchronously.
    """
    global container_id

    if container_id.strip() == "":
        container_id = str(uuid.uuid4())
        os.environ["CONTAINER_ID"] = container_id
    await browser_manager.async_initialize()


@app.post("/execute_task", description="Execute a given command related to web navigation and return the result.", response_model=ExecuteTaskResponse)
async def execute_task(query_model: CommandQueryModel):
    """
    Execute a web navigation command and return all results as a single JSON response.
    """
    notification_queue = Queue()  # type: ignore
    transaction_id = str(uuid.uuid4()) if query_model.clientid is None else query_model.clientid
    listener = register_notification_listener(notification_queue)
    
    try:
        # Collect all notifications and actions during execution
        all_notifications = []
        all_actions = []
        
        # Run the task and collect all notifications
        task = asyncio.create_task(process_command(
            query_model.command, 
            browser_manager, 
            query_model.planner_max_chat_round,
            query_model.browser_nav_max_chat_round, 
            query_model.llm_config
        ))
        
        # Collect notifications while task is running
        while not task.done() or not notification_queue.empty():
            try:
                notification = notification_queue.get_nowait()  # type: ignore
                notification["transaction_id"] = transaction_id
                notification["request_originator"] = query_model.request_originator
                all_notifications.append(notification)
                
                # Extract actions from action notifications
                ntype = str(notification.get("type", "")).lower()
                if ntype == "action":
                    action_obj = notification.get("action")
                    if isinstance(action_obj, dict):
                        all_actions.append(action_obj)
                        
            except Empty:
                if not task.done():
                    await asyncio.sleep(0.1)
                else:
                    # Give a small delay to catch any remaining notifications
                    await asyncio.sleep(0.2)
                    break
        
        # Wait for task to complete (if not already done)
        if not task.done():
            await task
        
        # Collect any remaining notifications after task completion
        max_remaining_checks = 10
        remaining_checks = 0
        while remaining_checks < max_remaining_checks and not notification_queue.empty():
            try:
                notification = notification_queue.get_nowait()  # type: ignore
                notification["transaction_id"] = transaction_id
                notification["request_originator"] = query_model.request_originator
                all_notifications.append(notification)
                
                ntype = str(notification.get("type", "")).lower()
                if ntype == "action":
                    action_obj = notification.get("action")
                    if isinstance(action_obj, dict):
                        all_actions.append(action_obj)
            except Empty:
                break
            remaining_checks += 1
        
        # Get final URL
        final_url = await browser_manager.get_current_url()
        
        return ExecuteTaskResponse(
            transaction_id=transaction_id,
            request_originator=query_model.request_originator,
            container_id=container_id,
            status="completed",
            notifications=all_notifications,
            actions=all_actions,
            final_url=final_url
        )
        
    except asyncio.CancelledError:
        return ExecuteTaskResponse(
            transaction_id=transaction_id,
            request_originator=query_model.request_originator,
            container_id=container_id,
            status="cancelled",
            notifications=all_notifications if 'all_notifications' in locals() else [],
            actions=all_actions if 'all_actions' in locals() else []
        )
    except Exception as e:
        logger.error(f"Error executing task {transaction_id}: {e}")
        return ExecuteTaskResponse(
            transaction_id=transaction_id,
            request_originator=query_model.request_originator,
            container_id=container_id,
            status="error",
            notifications=all_notifications if 'all_notifications' in locals() else [],
            actions=all_actions if 'all_actions' in locals() else [],
            error=str(e)
        )
    finally:
        # Clean up: unregister the listener
        try:
            browser_manager.notification_manager.unregister_listener(listener)
        except Exception as e:
            logger.warning(f"Failed to unregister listener: {e}")


async def process_command(command: str, playwright_manager: browserManager.PlaywrightManager, planner_max_chat_round: int, browser_nav_max_chat_round: int, llm_config:dict[str,Any]|None = None):
    """
    Process the command and send notifications.

    Args:
        command (str): The command to process.
        playwright_manager (PlaywrightManager): The manager handling browser interactions and notifications.
    """
    await playwright_manager.go_to_homepage() # Go to the homepage before processing the command
    current_url = await playwright_manager.get_current_url()
    await playwright_manager.notify_user("Processing command", MessageType.INFO)

    # Load the configuration using AgentsLLMConfig
    normalized_llm_config = None
    if llm_config is None:
        normalized_llm_config = AgentsLLMConfig()
    else:
        normalized_llm_config = AgentsLLMConfig(llm_config=llm_config)
        logger.info("Applied LLM config received via API.")

    # Retrieve planner agent and browser nav agent configurations
    planner_agent_config = normalized_llm_config.get_planner_agent_config()
    browser_nav_agent_config = normalized_llm_config.get_browser_nav_agent_config()

    ag = await AutogenWrapper.create(planner_agent_config, browser_nav_agent_config, planner_max_chat_round=planner_max_chat_round,
                                     browser_nav_max_chat_round=browser_nav_max_chat_round)
    command_exec_result = await ag.process_command(command, current_url)  # type: ignore
    messages=ag.agents_map["planner_agent"].chat_messages
    messages_str_keys = {str(key): value for key, value in messages.items()} # type: ignore

    with open(os.path.join(SOURCE_LOG_FOLDER_PATH, 'chat_messages.json'), 'w', encoding='utf-8') as f:
        json.dump(messages_str_keys, f, ensure_ascii=False, indent=4)
        logger.debug("Chat messages saved")

    if is_terminating_message(command_exec_result.summary):
        await playwright_manager.notify_user("DONE", MessageType.DONE)
    else:
        await playwright_manager.notify_user("Max turns reached", MessageType.MAX_TURNS_REACHED)


def register_notification_listener(notification_queue: Queue) -> Callable[[dict[str, str]], None]:  # type: ignore
    """
    Register the event generator as a listener in the NotificationManager.
    Returns the listener function so it can be unregistered later.
    """

    def listener(notification: dict[str, str]) -> None:
        notification["container_id"] = container_id  # Include the container ID (or UUID) in the notification
        notification_queue.put(notification)  # type: ignore

    browser_manager.notification_manager.register_listener(listener)
    return listener


if __name__ == "__main__":
    logger.info("**********Application Started**********")
    uvicorn.run("main:app", host=HOST, port=PORT, workers=WORKERS, reload=IS_DEBUG, log_level="info")
