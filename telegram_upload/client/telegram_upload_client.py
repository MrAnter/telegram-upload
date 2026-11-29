import asyncio
import hashlib
import os
import time
from typing import Iterable, Optional

import click
from telethon import TelegramClient, utils, helpers, custom
from telethon.crypto import AES
from telethon.errors import RPCError, FloodWaitError, InvalidBufferError
from telethon.network import MTProtoSender
from telethon.tl import types, functions, TLRequest
from telethon.utils import pack_bot_file_id

from telegram_upload.client.progress_bar import get_progress_bar
from telegram_upload.exceptions import TelegramUploadDataLoss, MissingFileError
from telegram_upload.upload_files import File
from telegram_upload.utils import grouper, async_to_sync, get_environment_integer

PARALLEL_UPLOAD_BLOCKS = get_environment_integer('TELEGRAM_UPLOAD_PARALLEL_UPLOAD_BLOCKS', 96)
UPLOAD_SENDERS = get_environment_integer('TELEGRAM_UPLOAD_SENDERS', 8)
ALBUM_FILES = 10
RETRIES = 3
MAX_RECONNECT_RETRIES = get_environment_integer('TELEGRAM_UPLOAD_MAX_RECONNECT_RETRIES', 5)
RECONNECT_TIMEOUT = get_environment_integer('TELEGRAM_UPLOAD_RECONNECT_TIMEOUT', 5)
MIN_RECONNECT_WAIT = get_environment_integer('TELEGRAM_UPLOAD_MIN_RECONNECT_WAIT', 2)
PART_TIMEOUT = get_environment_integer('TELEGRAM_UPLOAD_PART_TIMEOUT', 60)
UPLOAD_CONNECT_TIMEOUT = get_environment_integer('TELEGRAM_UPLOAD_CONNECT_TIMEOUT', 20)


class TelegramUploadClient(TelegramClient):
    parallel_upload_blocks = PARALLEL_UPLOAD_BLOCKS

    def __init__(self, *args, **kwargs):
        self.reconnecting_lock = asyncio.Lock()
        self.upload_semaphore = asyncio.Semaphore(self.parallel_upload_blocks)
        self._upload_senders = []
        super().__init__(*args, **kwargs)

    async def _upload_requesters(self):
        # Recovery is coordinated across the whole window, not individual senders.
        try:
            while len(self._upload_senders) < UPLOAD_SENDERS - 1:
                sender = MTProtoSender(self.session.auth_key, loggers=self._log,
                                       retries=0, auto_reconnect=False)
                try:
                    await asyncio.wait_for(sender.connect(self._connection(
                        self.session.server_address, self.session.port, self.session.dc_id,
                        loggers=self._log, proxy=self._proxy, local_addr=self._local_addr)),
                        UPLOAD_CONNECT_TIMEOUT)
                except BaseException:
                    await self._disconnect_upload_sender(sender)
                    raise
                self._upload_senders.append(sender)
        except BaseException:
            await self._close_upload_senders()
            raise
        return [self, *self._upload_senders]

    @staticmethod
    def _consume_disconnect_result(future):
        # Transport failures are already handled through the upload requests.
        # Retrieve the separate lifecycle result so it cannot become unhandled.
        if not future.cancelled():
            future.exception()

    async def _disconnect_upload_sender(self, sender):
        try:
            await asyncio.wait_for(sender.disconnect(), RECONNECT_TIMEOUT)
        finally:
            sender.disconnected.add_done_callback(self._consume_disconnect_result)

    async def _close_upload_senders(self):
        senders, self._upload_senders = self._upload_senders, []
        await asyncio.gather(*(self._disconnect_upload_sender(s) for s in senders),
                             return_exceptions=True)

    def forward_to(self, message, destinations):
        for destination in destinations:
            self.forward_messages(destination, [message])

    async def _send_album_media(self, entity, media, reply_to=None):
        entity = await self.get_input_entity(entity)
        request = functions.messages.SendMultiMediaRequest(
            entity, multi_media=media, silent=None, schedule_date=None, clear_draft=None,
            reply_to=types.InputReplyToMessage(reply_to_msg_id=reply_to) if reply_to else None,
        )
        result = await self(request)

        random_ids = [m.random_id for m in media]
        return self._get_response_message(random_ids, result, entity)

    def send_files_as_album(self, entity, files, delete_on_success=False, print_file_id=False,
                            forward=(), comment_to_v=None):
        reply_to = None
        if comment_to_v is not None:
            # Comments live in the linked discussion group, as replies to the
            # forwarded copy of the post.
            entity, reply_to = async_to_sync(self._get_comment_data(entity, comment_to_v))
        for files_group in grouper(ALBUM_FILES, files):
            media = self.send_files(entity, files_group, delete_on_success, print_file_id, forward, send_as_media=True)
            # Only the first item keeps the caption, or Telegram repeats it.
            for m in media[1:]:
                m.message = ''
            async_to_sync(self._send_album_media(entity, media, reply_to))

    def _send_file_message(self, entity, file, thumb, progress, comment_to):
        message = self.send_file(entity, file, thumb=thumb,
                                 file_size=file.file_size if isinstance(file, File) else None,
                                 caption=file.file_caption, force_document=file.force_file,
                                 progress_callback=progress, attributes=file.file_attributes,
                                 comment_to=comment_to)
        if hasattr(message.media, 'document') and file.file_size != message.media.document.size:
            raise TelegramUploadDataLoss(
                'Remote document size: {} bytes (local file size: {} bytes)'.format(
                    message.media.document.size, file.file_size))
        return message

    def _send_text_message(self, entity, text, progress, comment_to):
        message = self.send_file(entity, None, caption=text, progress_callback=progress, comment_to=comment_to)
        return message

    async def _send_media(self, entity, file: File, progress, thumb=None):
        entity = await self.get_input_entity(entity)
        # file_size is needed for large streams; attributes and
        # supports_streaming make it a playable video, not an attachment.
        supports_streaming = not file.force_file
        fh, fm, _ = await self._file_to_media(
            file, file_size=file.file_size, progress_callback=progress,
            attributes=file.file_attributes, thumb=thumb,
            force_document=file.force_file, supports_streaming=supports_streaming)
        if isinstance(fm, types.InputMediaUploadedPhoto):
            r = await self(functions.messages.UploadMediaRequest(
                entity, media=fm
            ))

            fm = utils.get_input_media(r.photo)
        elif isinstance(fm, types.InputMediaUploadedDocument):
            r = await self(functions.messages.UploadMediaRequest(
                entity, media=fm
            ))

            fm = utils.get_input_media(
                r.document, supports_streaming=supports_streaming)

        return types.InputSingleMedia(
            fm,
            message=file.file_caption,
            entities=None,
            # random_id is autogenerated
        )

    def send_one_file(self, entity, file: File, send_as_media: bool = False, thumb: Optional[str] = None,
                      retries=RETRIES, comment_to = None):
        message = None
        progress, bar = get_progress_bar('Uploading', file.file_name, file.file_size)

        try:
            try:
                # TODO: remove distinction?
                if send_as_media:
                    message = async_to_sync(self._send_media(entity, file, progress, thumb))
                else:
                    #message = self._send_text_message(entity, "Bho", progress, comment_to)
                    message = self._send_file_message(entity, file, thumb, progress, comment_to)
            finally:
                bar.render_finish()
        except FloodWaitError as e:
            click.echo(f'{e}. Waiting for {e.seconds} seconds.', err=True)
            time.sleep(e.seconds)
            message = self.send_one_file(entity, file, send_as_media, thumb, retries, comment_to)
        except RPCError as e:
            if retries > 0:
                click.echo(f'The file "{file.file_name}" could not be uploaded: {e}. Retrying...', err=True)
                message = self.send_one_file(entity, file, send_as_media, thumb, retries - 1, comment_to)
            else:
                click.echo(f'The file "{file.file_name}" could not be uploaded: {e}. It will not be retried.', err=True)
        return message

    def send_files(self, entity, files: Iterable[File], delete_on_success=False, print_file_id=False,
                   forward=(), send_as_media: bool = False, comment_to_v = None):
        has_files = False
        messages = []
        for file in files:
            has_files = True
            thumb = file.get_thumbnail()
            try:
                message = self.send_one_file(entity, file, send_as_media, thumb=thumb, comment_to=comment_to_v)
            finally:
                if thumb and not file.is_custom_thumbnail and os.path.lexists(thumb):
                    os.remove(thumb)
            if message is None:
                click.echo('Failed to upload file "{}"'.format(file.file_name), err=True)
            if message and print_file_id:
                click.echo('Uploaded successfully "{}" (file_id {})'.format(file.file_name,
                                                                            pack_bot_file_id(message.media)))
            if message and delete_on_success:
                click.echo('Deleting "{}"'.format(file))
                os.remove(file.path)
            if message:
                self.forward_to(message, forward)
                messages.append(message)
        if not has_files:
            raise MissingFileError('Files do not exist.')
        return messages

    async def upload_file(
            self: 'TelegramClient',
            file: 'hints.FileLike',
            *,
            part_size_kb: float = None,
            file_size: int = None,
            file_name: str = None,
            use_cache: type = None,
            key: bytes = None,
            iv: bytes = None,
            progress_callback: 'hints.ProgressCallback' = None) -> 'types.TypeInputFile':
        """
        Uploads a file to Telegram's servers, without sending it.

        .. note::

            Generally, you want to use `send_file` instead.

        This method returns a handle (an instance of :tl:`InputFile` or
        :tl:`InputFileBig`, as required) which can be later used before
        it expires (they are usable during less than a day).

        Uploading a file will simply return a "handle" to the file stored
        remotely in the Telegram servers, which can be later used on. This
        will **not** upload the file to your own chat or any chat at all.

        Arguments
            file (`str` | `bytes` | `file`):
                The path of the file, byte array, or stream that will be sent.
                Note that if a byte array or a stream is given, a filename
                or its type won't be inferred, and it will be sent as an
                "unnamed application/octet-stream".

            part_size_kb (`int`, optional):
                Chunk size when uploading files. The larger, the less
                requests will be made (up to 512KB maximum).

            file_size (`int`, optional):
                The size of the file to be uploaded, which will be determined
                automatically if not specified.

                If the file size can't be determined beforehand, the entire
                file will be read in-memory to find out how large it is.

            file_name (`str`, optional):
                The file name which will be used on the resulting InputFile.
                If not specified, the name will be taken from the ``file``
                and if this is not a `str`, it will be ``"unnamed"``.

            use_cache (`type`, optional):
                This parameter currently does nothing, but is kept for
                backward-compatibility (and it may get its use back in
                the future).

            key ('bytes', optional):
                In case of an encrypted upload (secret chats) a key is supplied

            iv ('bytes', optional):
                In case of an encrypted upload (secret chats) an iv is supplied

            progress_callback (`callable`, optional):
                A callback function accepting two parameters:
                ``(sent bytes, total)``.

                When sending an album, the callback will receive a number
                between 0 and the amount of files as the "sent" parameter,
                and the amount of files as the "total". Note that the first
                parameter will be a floating point number to indicate progress
                within a file (e.g. ``2.5`` means it has sent 50% of the third
                file, because it's between 2 and 3).

        Returns
            :tl:`InputFileBig` if the file size is larger than 10MB,
            `InputSizedFile <telethon.tl.custom.inputsizedfile.InputSizedFile>`
            (subclass of :tl:`InputFile`) otherwise.

        Example
            .. code-block:: python

                # Photos as photo and document
                file = await client.upload_file('photo.jpg')
                await client.send_file(chat, file)                       # sends as photo
                await client.send_file(chat, file, force_document=True)  # sends as document

                file.name = 'not a photo.jpg'
                await client.send_file(chat, file, force_document=True)  # document, new name

                # As song or as voice note
                file = await client.upload_file('song.ogg')
                await client.send_file(chat, file)                   # sends as song
                await client.send_file(chat, file, voice_note=True)  # sends as voice note
        """
        if isinstance(file, (types.InputFile, types.InputFileBig)):
            return file  # Already uploaded

        async with helpers._FileStream(file, file_size=file_size) as stream:
            # Opening the stream will determine the correct file size
            file_size = stream.file_size

            if not part_size_kb:
                part_size_kb = utils.get_appropriated_part_size(file_size)

            if part_size_kb > 512:
                raise ValueError('The part size must be less or equal to 512KB')

            part_size = int(part_size_kb * 1024)
            if part_size % 1024 != 0:
                raise ValueError(
                    'The part size must be evenly divisible by 1024')

            # Set a default file name if None was specified
            file_id = helpers.generate_random_long()
            if not file_name:
                file_name = stream.name or str(file_id)

            # If the file name lacks extension, add it if possible.
            # Else Telegram complains with `PHOTO_EXT_INVALID_ERROR`
            # even if the uploaded image is indeed a photo.
            if not os.path.splitext(file_name)[-1]:
                file_name += utils._get_extension(stream)

            # Determine whether the file is too big (over 10MB) or not
            # Telegram does make a distinction between smaller or larger files
            is_big = file_size > 10 * 1024 * 1024
            hash_md5 = hashlib.md5()

            part_count = (file_size + part_size - 1) // part_size
            self._log[__name__].info('Uploading file of %d bytes in %d chunks of %d',
                                    file_size, part_count, part_size)

            confirmed = 0
            part_index = 0
            try:
                while part_index < part_count:
                    pending = []
                    for _ in range(min(max(1, self.parallel_upload_blocks), part_count - part_index)):
                        part = await asyncio.to_thread(stream.read, part_size)
                        if not isinstance(part, bytes):
                            raise TypeError('The file must be opened in binary mode.')
                        expected = min(part_size, file_size - part_index * part_size)
                        if len(part) != expected:
                            raise ValueError('The file changed or could not be read completely.')
                        if key and iv:
                            part = AES.encrypt_ige(part, key, iv)
                        if not is_big:
                            hash_md5.update(part)
                        request = (functions.upload.SaveBigFilePartRequest(
                            file_id, part_index, part_count, part) if is_big else
                            functions.upload.SaveFilePartRequest(file_id, part_index, part))
                        pending.append((request, expected))
                        part_index += 1
                    for attempt in range(MAX_RECONNECT_RETRIES + 1):
                        tasks = []
                        try:
                            requesters = await self._upload_requesters() if is_big else [self]

                            async def send(slot, item):
                                nonlocal confirmed
                                request, size = item
                                requester = requesters[slot % len(requesters)]
                                result = await asyncio.wait_for(
                                    requester(request) if requester is self else requester.send(request),
                                    PART_TIMEOUT)
                                if result is not True:
                                    raise RuntimeError('Telegram did not acknowledge the file part.')
                                confirmed += size
                                if progress_callback:
                                    await helpers._maybe_await(progress_callback(confirmed, file_size))
                                return True

                            tasks = [asyncio.create_task(send(slot, item))
                                     for slot, item in enumerate(pending)]
                            results = await asyncio.gather(*tasks, return_exceptions=True)
                        except (ConnectionError, OSError, EOFError, asyncio.TimeoutError, InvalidBufferError) as error:
                            results = [error] * len(pending)
                        finally:
                            for task in tasks:
                                if not task.done():
                                    task.cancel()
                            await asyncio.gather(*tasks, return_exceptions=True)
                        failed = [item for item, result in zip(pending, results) if result is not True]
                        errors = [result for result in results if result is not True]
                        if not failed:
                            break
                        for error in errors:
                            transient = isinstance(error, (ConnectionError, OSError, EOFError, asyncio.TimeoutError,
                                                           InvalidBufferError, FloodWaitError))
                            if not transient or attempt == MAX_RECONNECT_RETRIES:
                                raise error
                        delay = max(10 * 2 ** attempt,
                                    max((e.seconds for e in errors if isinstance(e, FloodWaitError)), default=0))
                        click.echo(f'Telegram connection interrupted or rate limited: waiting {delay} s before '
                                   f'retrying {len(failed)} unacknowledged parts.', err=True)
                        await self._close_upload_senders()
                        await asyncio.wait_for(self.disconnect(), UPLOAD_CONNECT_TIMEOUT)
                        await asyncio.sleep(delay)
                        # Rebuild the sender pool on the next attempt, after the cooldown.
                        try:
                            await asyncio.wait_for(self.connect(), UPLOAD_CONNECT_TIMEOUT)
                        except (ConnectionError, OSError, EOFError, asyncio.TimeoutError, InvalidBufferError):
                            # The next attempt still has a bounded timeout.
                            pass
                        pending = failed
            finally:
                await self._close_upload_senders()
        if is_big:
            return types.InputFileBig(file_id, part_count, file_name)
        else:
            return custom.InputSizedFile(
                file_id, part_count, file_name, md5=hash_md5, size=file_size
            )

    # endregion

    async def _send_file_part(self, request: TLRequest, part_index: int, part_count: int, pos: int, file_size: int,
                              progress_callback: Optional['hints.ProgressCallback'] = None, retry: int = 0,
                              requester=None) -> None:
        """
        Submit the file request part to Telegram. This method waits for the request to be executed, logs the upload,
        and releases the semaphore to allow further uploading.

        :param request: SaveBigFilePartRequest or SaveFilePartRequest. This request will be awaited.
        :param part_index: Part index as integer. Used in logging.
        :param part_count: Total parts count as integer. Used in logging.
        :param pos: Number of part as integer. Used for progress bar.
        :param file_size: Total file size. Used for progress bar.
        :param progress_callback: Callback to use after submit the request. Optional.
        :param requester: Connection to send the request through. Defaults to the client.
        :return: None
        """
        requester = requester or self
        result = None
        try:
            result = await (requester(request) if requester is self else requester.send(request))
        except InvalidBufferError as e:
            if e.code == 429:
                # Too many connections
                click.echo(f'Too many connections to Telegram servers.', err=True)
            else:
                self.upload_semaphore.release()
                raise
        except ConnectionError:
            # Retry to send the file part
            click.echo(f'Detected connection error. Retrying...', err=True)
        else:
            self.upload_semaphore.release()
        if result is None and retry < MAX_RECONNECT_RETRIES:
            # An error occurred, retry
            await asyncio.sleep(max(MIN_RECONNECT_WAIT, retry * MIN_RECONNECT_WAIT))
            await self.reconnect()
            await self._send_file_part(
                request, part_index, part_count, pos, file_size, progress_callback, retry + 1
            )
        elif result:
            self._log[__name__].debug('Uploaded %d/%d',
                                      part_index + 1, part_count)
            if progress_callback:
                await helpers._maybe_await(progress_callback(pos, file_size))
        else:
            self.upload_semaphore.release()
            raise RuntimeError(
                'Failed to upload file part {}.'.format(part_index))

    async def _update_loop(self) -> None:
        """Skip Telethon's update loop when updates are disabled.

        Telethon starts it on every connect even with receive_updates=False, so
        each reconnection leaves one more loop running on the same MessageBox.
        Two of them racing make apply_difference raise, killing the upload after
        the file has already been sent. An uploader never reads updates anyway.
        """
        if self._no_updates:
            return
        await super()._update_loop()

    def decrease_upload_semaphore(self):
        """
        Decreases the upload semaphore by one. This method is used to reduce the number of parallel uploads.
        :return:
        """
        if self.parallel_upload_blocks > 1:
            self.parallel_upload_blocks -= 1
            self.loop.create_task(self.upload_semaphore.acquire())

    async def reconnect(self):
        """
        Reconnects to Telegram servers.

        :return: None
        """
        await self.reconnecting_lock.acquire()
        if self.is_connected():
            # Reconnected in another task
            self.reconnecting_lock.release()
            return
        self.decrease_upload_semaphore()
        try:
            click.echo(f'Reconnecting to Telegram servers...')
            await asyncio.wait_for(self.connect(), RECONNECT_TIMEOUT)
            click.echo(f'Reconnected to Telegram servers.')
        except InvalidBufferError:
            click.echo(f'InvalidBufferError connecting to Telegram servers.', err=True)
        except asyncio.TimeoutError:
            click.echo(f'Timeout connecting to Telegram servers.', err=True)
        finally:
            self.reconnecting_lock.release()
