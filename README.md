# GofileTransloader
Telegram bot that stream-uploads files and URLs directly to Gofile without intermediate storage.

## Features
- Stream upload Telegram files to Gofile
- Transload URLs directly to Gofile (no local storage)
- Direct download link generation (via proxy)
- Per-user Gofile API token
- Auto direct link toggle in settings

## Setup
1. Copy `.env.sample` to `.env` and fill in values
2. `pip install -r requirements.txt`
3. `python transloader.py`

## Commands
- `/start` - Welcome message
- `/help` - Usage instructions
- `/set_token` - Set your Gofile API token
- `/settings` - View/toggle settings
- `/directlink_on` - Enable auto direct link generation
- `/directlink_off` - Disable auto direct link generation
- `/cancel` - Cancel current operation

## Admin Commands
- `/a <chat_id>` - Allow user
- `/d <chat_id>` - Block user
