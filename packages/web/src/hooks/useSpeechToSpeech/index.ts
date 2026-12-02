import { useEffect, useRef, useState } from 'react';
import { events, EventsChannel } from 'aws-amplify/data';
import { AudioPlayer } from './AudioPlayer';
import { AudioRecorder } from './AudioRecorder';
import { v4 as uuid } from 'uuid';
import useHttp from '../../hooks/useHttp';
import useChatHistory from './useChatHistory';
import useChatApi from '../useChatApi';
import { findModelByModelId } from '../useModel';
import { getPrompter } from '../../prompts';
import {
  SpeechToSpeechEventType,
  SpeechToSpeechEvent,
  Model,
  ToBeRecordedMessage,
} from 'generative-ai-use-cases';

const NAMESPACE = import.meta.env.VITE_APP_SPEECH_TO_SPEECH_NAMESPACE!;
const MIN_AUDIO_CHUNKS_PER_BATCH = 10;
const MAX_AUDIO_CHUNKS_PER_BATCH = 20;

const arrayBufferToBase64 = (buffer: ArrayBuffer) => {
  const binary = [];
  const bytes = new Uint8Array(buffer);
  for (let i = 0; i < bytes.byteLength; i++) {
    binary.push(String.fromCharCode(bytes[i]));
  }
  return btoa(binary.join(''));
};

const base64ToFloat32Array = (base64String: string) => {
  try {
    const binaryString = atob(base64String);
    const bytes = new Uint8Array(binaryString.length);
    for (let i = 0; i < binaryString.length; i++) {
      bytes[i] = binaryString.charCodeAt(i);
    }

    const int16Array = new Int16Array(bytes.buffer);
    const float32Array = new Float32Array(int16Array.length);
    for (let i = 0; i < int16Array.length; i++) {
      float32Array[i] = int16Array[i] / 32768.0;
    }

    return float32Array;
  } catch (error) {
    console.error('Error in base64ToFloat32Array:', error);
    throw error;
  }
};

export const useSpeechToSpeech = () => {
  const api = useHttp();
  const { createChat, createMessages, predictTitle } = useChatApi();
  const {
    clear,
    messages,
    setupSystemPrompt,
    onTextStart,
    onTextOutput,
    onTextStop,
    isAssistantSpeeching,
  } = useChatHistory();
  const [isActive, setIsActive] = useState(false);
  const [isLoading, setIsLoading] = useState(false);
  const systemPromptRef = useRef<string>('');
  const modelRef = useRef<Model | null>(null);
  const audioPlayerRef = useRef<AudioPlayer | null>(null);
  const audioRecorderRef = useRef<AudioRecorder | null>(null);
  const channelRef = useRef<EventsChannel | null>(null);
  const audioInputQueue = useRef<string[]>([]);
  const [errorMessages, setErrorMessages] = useState<string[]>([]);
  // Audio usage tracking
  const audioInputSecondsRef = useRef<number>(0);
  const audioOutputSecondsRef = useRef<number>(0);
  // Guard against duplicate closeSession calls (e.g. stop button + backend 'end' event)
  const isClosingRef = useRef(false);
  // Track messages via ref to avoid stale closure in AppSync subscription callbacks
  const messagesRef = useRef(messages);
  useEffect(() => {
    messagesRef.current = messages;
  }, [messages]);

  const resetState = () => {
    setIsLoading(false);
    setIsActive(false);
    audioRecorderRef.current = null;
    audioPlayerRef.current = null;
    channelRef.current = null;
    audioInputQueue.current = [];
    audioInputSecondsRef.current = 0;
    audioOutputSecondsRef.current = 0;
    modelRef.current = null;
    isClosingRef.current = false;
  };

  const dispatchEvent = async (
    event: SpeechToSpeechEventType,
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    data: any = undefined
  ) => {
    if (channelRef.current) {
      await channelRef.current.publish({
        direction: 'ctob',
        event,
        data,
      } as SpeechToSpeechEvent);
    }
  };

  const initAudio = async () => {
    const audioPlayer = new AudioPlayer();
    audioPlayerRef.current = audioPlayer;

    const audioRecorder = new AudioRecorder();
    audioRecorder.addEventListener(
      'onAudioRecorded',
      (audioData: Int16Array) => {
        const base64Data = arrayBufferToBase64(audioData.buffer as ArrayBuffer);
        audioInputQueue.current.push(base64Data);
        // Count audio input seconds (16kHz sample rate)
        audioInputSecondsRef.current += audioData.length / 16000;
      }
    );

    // Add error listener to handle microphone permission issues
    audioRecorder.addEventListener(
      'onError',
      (error: { type: string; message: string }) => {
        console.error('Audio recorder error:', error.type, error.message);
        // You can add UI notification here if needed
        if (
          error.type === 'NotAllowedError' ||
          error.type === 'PermissionDeniedError'
        ) {
          // Handle microphone permission denied specifically
          resetState();
          setErrorMessages([
            ...errorMessages,
            'The microphone is not available. Please grant permission to use the microphone.',
          ]);
        }
      }
    );

    audioRecorderRef.current = audioRecorder;
  };

  const processAudioInput = async () => {
    if (audioInputQueue.current.length > MIN_AUDIO_CHUNKS_PER_BATCH) {
      const chunksToProcess: string[] = [];

      let processedChunks = 0;

      while (
        audioInputQueue.current.length > 0 &&
        processedChunks < MAX_AUDIO_CHUNKS_PER_BATCH
      ) {
        const chunk = audioInputQueue.current.shift();

        if (chunk) {
          chunksToProcess.push(chunk);
          processedChunks += 1;
        }
      }

      await dispatchEvent('audioInput', chunksToProcess);
    }

    setTimeout(() => processAudioInput(), 0);
  };

  const connectToAppSync = async (model: Model, voiceId?: string) => {
    audioInputQueue.current = [];

    const channelId = uuid();
    const channel = await events.connect(`/${NAMESPACE}/${channelId}`);

    channelRef.current = channel;
    channel.subscribe({
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      next: (data: any) => {
        const event = data?.event;
        if (event && event.direction === 'btoc') {
          if (event.event === 'ready') {
            startRecording().then(() => {
              setIsLoading(false);
            });
          } else if (event.event === 'end') {
            closeSession();
          } else if (event.event === 'audioOutput' && audioPlayerRef.current) {
            const chunks: string[] = event.data;

            while (chunks.length > 0) {
              const chunk = chunks.shift();

              if (chunk) {
                const audioData = base64ToFloat32Array(chunk);
                audioPlayerRef.current.playAudio(audioData);
                // Count audio output seconds (24kHz sample rate)
                audioOutputSecondsRef.current += audioData.length / 24000;
              }
            }
          } else if (event.event === 'textStart') {
            onTextStart(event.data);
          } else if (event.event === 'textOutput') {
            onTextOutput(event.data);
          } else if (event.event === 'textStop') {
            onTextStop(event.data);

            if (
              event.data.stopReason &&
              event.data.stopReason === 'INTERRUPTED'
            ) {
              audioPlayerRef.current?.bargeIn();
            }
          }
        }
      },
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      error: (e: any) => {
        console.error(e);
      },
    });

    await api.post('speech-to-speech', { channel: channelId, model, voiceId });
  };

  const startRecording = async () => {
    if (
      !audioPlayerRef.current ||
      !audioRecorderRef.current ||
      !systemPromptRef.current
    ) {
      return;
    }

    await dispatchEvent('promptStart');
    await dispatchEvent('systemPrompt', systemPromptRef.current);
    await dispatchEvent('audioStart');

    setupSystemPrompt(systemPromptRef.current);

    await audioPlayerRef.current.start();

    // Start recording using the AudioRecorder and check for success
    const success = await audioRecorderRef.current.start();

    if (!success) {
      return;
    }

    setIsActive(true);

    processAudioInput();
  };

  const stopRecording = async () => {
    setIsActive(false);

    if (audioRecorderRef.current) {
      audioRecorderRef.current.stop();
      audioRecorderRef.current = null;
    }

    if (audioPlayerRef.current) {
      audioPlayerRef.current.stop();
      audioPlayerRef.current = null;
    }

    await dispatchEvent('audioStop');
  };

  const startSession = async (
    systemPrompt: string,
    model: Model,
    voiceId?: string
  ) => {
    if (isActive || isLoading) {
      return;
    }

    clear();

    setIsLoading(true);

    systemPromptRef.current = systemPrompt;
    modelRef.current = model;
    audioInputSecondsRef.current = 0;
    audioOutputSecondsRef.current = 0;

    await connectToAppSync(model, voiceId);
    await initAudio();
  };

  const closeSession = async () => {
    if (isClosingRef.current) return;
    isClosingRef.current = true;

    await stopRecording();

    // Disconnect AppSync channel after stopRecording to ensure 'audioStop'
    // is dispatched, but before DB save to prevent backend 'end' event
    // from triggering a duplicate closeSession call
    if (channelRef.current) {
      channelRef.current.close();
      channelRef.current = null;
    }

    // Save messages and record audio usage
    try {
      const conversationMessages = messagesRef.current.filter(
        (m) => m.role !== 'system'
      );
      if (conversationMessages.length > 0) {
        const { chat } = await createChat();
        const toBeRecordedMessages: ToBeRecordedMessage[] =
          conversationMessages.map((m, i, arr) => ({
            role: m.role,
            content: m.content,
            messageId: uuid(),
            usecase: '/voice-chat',
            llmType: modelRef.current?.modelId || 'amazon.nova-sonic-v1:0',
            // Record audio seconds on the last assistant message
            metadata:
              m.role === 'assistant' && i === arr.length - 1
                ? {
                    usage: {
                      inputTokens: 0,
                      outputTokens: 0,
                      totalTokens: 0,
                    },
                    audioInputSeconds: audioInputSecondsRef.current,
                    audioOutputSeconds: audioOutputSecondsRef.current,
                  }
                : undefined,
          }));
        await createMessages(chat.chatId, { messages: toBeRecordedMessages });

        // Generate title (fire-and-forget)
        const titleModelId =
          modelRef.current?.modelId || 'amazon.nova-sonic-v1:0';
        const titleModel = findModelByModelId(titleModelId);
        if (titleModel) {
          const prompter = getPrompter(titleModelId);
          predictTitle({
            model: titleModel,
            chat,
            prompt: prompter.setTitlePrompt({
              messages: conversationMessages.map((m) => ({
                role: m.role,
                content: m.content,
              })),
            }),
            id: '/title',
          }).catch(() => {});
        }
      }
    } catch (err) {
      console.error('Failed to save voice chat messages:', err);
    }

    // Reset state (isClosingRef is intentionally NOT reset here;
    // it is only reset in resetState() when starting a new session)
    audioInputSecondsRef.current = 0;
    audioOutputSecondsRef.current = 0;
    modelRef.current = null;

    setIsActive(false);
    setIsLoading(false);
  };

  return {
    messages,
    isActive,
    isLoading,
    isAssistantSpeeching,
    startSession,
    closeSession,
    errorMessages,
  };
};
