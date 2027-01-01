# ThinLine Radio call download

Download every archived call for one radio system on one calendar date from a ThinLine Radio server you can already listen to.

The script signs in the same way the web scanner does, searches the archive, and saves:

- audio files
- a `manifest.csv` and `calls.json`
- transcript text files when the server has a transcript

It uses Python 3.10 or newer and only the standard library.

## Setup

The account needs archive playback access. If the server requires listener sign-in, use that account's PIN.

```bash
export TLR_PIN='your-listener-pin'
python3 download_calls.py --url https://radio.example.com --list-systems
```

## Download a day

```bash
python3 download_calls.py \
  --url https://radio.example.com \
  --system "County Fire" \
  --date 2026-12-30
```

`--system` accepts the system ref or its label. Repeat `--system` to download several systems into one folder, ordered by call time across those systems. The date is interpreted in the server timezone when the server publishes one. Override that with `--tz America/New_York`.

To download only calls from a certain time through the end of that date, add `--start-time`. `8PM`, `8:00 PM`, and `20:00` all mean 8:00 in the evening. A call stamped exactly at that time is included.

```bash
python3 download_calls.py \
  --url https://radio.example.com \
  --system "County Fire" \
  --date 2026-12-30 \
  --start-time 8PM
```

Optional filters and output:

```bash
python3 download_calls.py \
  --url https://radio.example.com \
  --system 42 \
  --date 2026-12-30 \
  --talkgroup 101 \
  --talkgroup "Fire Dispatch" \
  --out downloads
```

`--dry-run` lists the matching calls without saving audio. Re-running the same download skips audio files that are already present. Use `--force` to download them again.

ThinLine Radio uses ffmpeg on the server to store each call, usually as AAC audio in an `.m4a` file. The download saves that stored recording. To convert the saved files to MP3, install ffmpeg on the computer that runs this script and add `--mp3`:

```bash
python3 download_calls.py \
  --url https://radio.example.com \
  --system "County Fire" \
  --date 2026-12-30 \
  --mp3
```

To line the recordings up for splicing, repeat `--system`. The script searches each system, then writes every call into one folder in time order. File names start with a sequence number, so the next transmission sits next to the previous one even when two calls share a timestamp.

```bash
python3 download_calls.py \
  --url https://radio.example.com \
  --system 42 \
  --system 7 \
  --system 15 \
  --date 2026-12-30 \
  --start-time 8PM
```

Files are written under `downloads/<date>_<system>/`. When `--start-time` is set, the folder name also includes that time, for example `downloads/2026-12-30_2000_County_Fire/`. A combined download uses each system label in the folder name. Audio and transcript names start with the call time, then the talkgroup name, so a folder listing stays in chronological order:

```text
downloads/2026-12-30_County_Fire/
  audio/2026-12-30_14-30-12_Fire_Dispatch_12345.m4a
  transcripts/2026-12-30_14-30-12_Fire_Dispatch_12345.txt
  manifest.csv
  calls.json
```

A combined download looks like this:

```text
downloads/2026-12-30_2000_County_Fire_County_Police/
  audio/0001_2026-12-30_20-01-04_County_Fire_Fire_Dispatch_12345.m4a
  audio/0002_2026-12-30_20-01-18_County_Police_Dispatch_12390.m4a
  transcripts/0001_2026-12-30_20-01-04_County_Fire_Fire_Dispatch_12345.txt
  manifest.csv
  calls.json
```

## Notes

- The public transcripts API only lists calls that were transcribed. This script uses the scanner archive search so calls without transcripts are included.
- Delayed calls stay hidden until the server releases them for your account.
- If the server rate-limits downloads, the script waits and retries that call once.
- Keep the PIN out of shared scripts and shell history when you can. `TLR_PIN` is the preferred way to pass it.
