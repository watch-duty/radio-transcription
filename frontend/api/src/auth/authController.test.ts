import type * as express from 'express';

import { beforeEach, describe, expect, it, vi } from 'vitest';

import { AuthController, UsersController } from './authController.js';

import { HttpError } from '../utils.js';

const { mockGetToken, mockRefreshAccessToken, mockSetCredentials, mockState } =
  vi.hoisted(() => ({
    mockGetToken: vi.fn(),
    mockRefreshAccessToken: vi.fn(),
    mockSetCredentials: vi.fn(),
    mockState: {
      allowedOrigin: 'http://localhost:5173',
    },
  }));

vi.mock('google-auth-library', () => {
  class MockOAuth2Client {
    getToken = mockGetToken;
    refreshAccessToken = mockRefreshAccessToken;
    setCredentials = mockSetCredentials;
  }

  const OAuth2Client = MockOAuth2Client;
  return { OAuth2Client };
});

vi.mock('../config.js', () => ({
  AUTH_BACKEND: 'google',
  get ALLOWED_ORIGIN() {
    return mockState.allowedOrigin;
  },
  GOOGLE_AUTH_CLIENT_ID: 'test-google-client-id',
  GOOGLE_AUTH_CLIENT_SECRET: 'test-google-client-secret',
}));

describe('AuthController', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mockState.allowedOrigin = 'http://localhost:5173';
  });

  describe('login', () => {
    it('should successfully set cookie and return idToken', async () => {
      mockGetToken.mockResolvedValueOnce({
        tokens: {
          refresh_token: 'test_refresh_token',
          id_token: 'test_id_token',
        },
      });

      const controller = new AuthController();
      const mockCookie = vi.fn();
      const mockReq = {
        res: {
          cookie: mockCookie,
        },
      } as unknown as express.Request;

      const result = await controller.login({ code: 'test_code' }, mockReq);

      expect(result).toEqual({ idToken: 'test_id_token' });
      expect(mockGetToken).toHaveBeenCalledWith('test_code');
      expect(mockCookie).toHaveBeenCalledWith(
        'refresh_token',
        'test_refresh_token',
        expect.objectContaining({
          httpOnly: true,
          secure: false,
          sameSite: 'lax',
        })
      );
    });

    it('should successfully set cookie with secure=true and sameSite="none" for non-localhost cross-origin request', async () => {
      mockState.allowedOrigin = 'https://app.mywebsite.org';

      mockGetToken.mockResolvedValueOnce({
        tokens: {
          refresh_token: 'prod_refresh_token',
          id_token: 'test_id_token',
        },
      });

      const controller = new AuthController();
      const mockCookie = vi.fn();
      const mockReq = {
        res: {
          cookie: mockCookie,
        },
      } as unknown as express.Request;

      const result = await controller.login({ code: 'test_code' }, mockReq);

      expect(result).toEqual({ idToken: 'test_id_token' });
      expect(mockCookie).toHaveBeenCalledWith(
        'refresh_token',
        'prod_refresh_token',
        expect.objectContaining({
          httpOnly: true,
          secure: true,
          sameSite: 'none',
        })
      );
    });

    it('should throw when Google responds with no id_token and overwrite status to 401', async () => {
      mockGetToken.mockResolvedValueOnce({
        tokens: {
          refresh_token: 'test_refresh_token',
        },
      });

      const controller = new AuthController();
      const mockReq = {
        res: {
          cookie: vi.fn(),
        },
      } as unknown as express.Request;

      await expect(
        controller.login({ code: 'test_code' }, mockReq)
      ).rejects.toThrow('No ID token returned from Google');
    });

    it('should bubble exceptions up with status 401 on google auth failures', async () => {
      mockGetToken.mockRejectedValueOnce(
        new Error('Invalid authorization token')
      );

      const controller = new AuthController();
      const mockReq = {
        res: {
          cookie: vi.fn(),
        },
      } as unknown as express.Request;

      await expect(
        controller.login({ code: 'invalid_code' }, mockReq)
      ).rejects.toThrow('Invalid authorization token');
    });
  });

  describe('refresh', () => {
    it('should successfully return refreshed idToken and set rotated cookie when available', async () => {
      mockRefreshAccessToken.mockResolvedValueOnce({
        credentials: {
          id_token: 'refreshed_id_token',
          refresh_token: 'rotated_refresh_token',
        },
      });

      const controller = new AuthController();
      const mockCookie = vi.fn();
      const mockReq = {
        cookies: {
          refresh_token: 'test_refresh_token',
        },
        res: {
          cookie: mockCookie,
        },
      } as unknown as express.Request;

      const result = await controller.refresh(mockReq);

      expect(result).toEqual({ idToken: 'refreshed_id_token' });
      expect(mockSetCredentials).toHaveBeenCalledWith({
        refresh_token: 'test_refresh_token',
      });

      // Rotated cookie configuration check
      expect(mockCookie).toHaveBeenCalledWith(
        'refresh_token',
        'rotated_refresh_token',
        expect.objectContaining({
          httpOnly: true,
          secure: false,
          sameSite: 'lax',
        })
      );
    });

    it('does not leak refresh tokens between concurrent sessions', async () => {
      // Model OAuth2Client: credentials live on the instance, and
      // refreshAccessToken() re-reads refresh_token after its network call.
      let inFlight = 0;
      let markBothInFlight!: () => void;
      const bothInFlight = new Promise<void>((resolve) => {
        markBothInFlight = resolve;
      });
      let releaseNetwork!: () => void;
      const network = new Promise<void>((resolve) => {
        releaseNetwork = resolve;
      });
      type FakeClient = { credentials: { refresh_token?: string } };

      try {
        mockSetCredentials.mockImplementation(function (
          this: FakeClient,
          credentials: { refresh_token: string }
        ) {
          this.credentials = credentials;
        });
        mockRefreshAccessToken.mockImplementation(async function (
          this: FakeClient
        ) {
          const sent = this.credentials.refresh_token;
          inFlight += 1;
          if (inFlight === 2) {
            markBothInFlight();
          }
          await network;
          return {
            credentials: {
              id_token: `id_for_${sent}`,
              refresh_token: this.credentials.refresh_token,
            },
          };
        });

        const makeReq = (
          refreshToken: string,
          cookie: ReturnType<typeof vi.fn>
        ) =>
          ({
            cookies: { refresh_token: refreshToken },
            res: { cookie },
          }) as unknown as express.Request;
        const cookieA = vi.fn();
        const cookieB = vi.fn();

        const pendingA = new AuthController().refresh(
          makeReq('refresh_a', cookieA)
        );
        const pendingB = new AuthController().refresh(
          makeReq('refresh_b', cookieB)
        );
        // Both refreshes must be suspended inside the network call before it
        // completes, or the test would not exercise the overlap. Racing the
        // pending requests fails fast if either rejects first.
        await Promise.race([bothInFlight, pendingA, pendingB]);
        expect(inFlight).toBe(2);

        releaseNetwork();
        const [resultA, resultB] = await Promise.all([pendingA, pendingB]);

        expect(resultA).toEqual({ idToken: 'id_for_refresh_a' });
        expect(resultB).toEqual({ idToken: 'id_for_refresh_b' });
        expect(cookieA).toHaveBeenCalledWith(
          'refresh_token',
          'refresh_a',
          expect.anything()
        );
        expect(cookieB).toHaveBeenCalledWith(
          'refresh_token',
          'refresh_b',
          expect.anything()
        );
      } finally {
        releaseNetwork();
        mockSetCredentials.mockReset();
        mockRefreshAccessToken.mockReset();
      }
    });

    it('should throw 401 if no refresh token exists in session cookies', async () => {
      const controller = new AuthController();
      const mockReq = {
        cookies: {},
      } as unknown as express.Request;

      await expect(controller.refresh(mockReq)).rejects.toThrow(
        'No refresh token in session'
      );
    });

    it('should throw and overwrite status to 401 when refreshed id token is missing from Google credentials', async () => {
      mockRefreshAccessToken.mockResolvedValueOnce({
        credentials: {
          refresh_token: 'rotated_refresh_token',
        },
      });

      const controller = new AuthController();
      const mockReq = {
        cookies: {
          refresh_token: 'test_refresh_token',
        },
      } as unknown as express.Request;

      await expect(controller.refresh(mockReq)).rejects.toThrow(
        'Failed to refresh ID token'
      );
    });

    it('should bubble exception and set status 401 on credential failure', async () => {
      mockRefreshAccessToken.mockRejectedValueOnce(
        new Error('Credentials validation error')
      );

      const controller = new AuthController();
      const mockReq = {
        cookies: {
          refresh_token: 'stale_refresh_token',
        },
      } as unknown as express.Request;

      await expect(controller.refresh(mockReq)).rejects.toThrow(
        'Credentials validation error'
      );
    });
  });

  describe('logout', () => {
    it('should clear cookie storage values and respond with status 204', async () => {
      const controller = new AuthController();
      const mockClearCookie = vi.fn();
      const mockReq = {
        res: {
          clearCookie: mockClearCookie,
        },
      } as unknown as express.Request;

      await controller.logout(mockReq);

      expect(mockClearCookie).toHaveBeenCalledWith('refresh_token');
      expect(controller.getStatus()).toBe(204);
    });
  });
});

describe('UsersController', () => {
  it('should return user info when authenticated user is present', async () => {
    const controller = new UsersController();
    const mockReq = {
      user: {
        email: 'test@email.org',
        isAdmin: true,
      },
    } as unknown as express.Request;

    const result = await controller.getUserInfo(mockReq);

    expect(result).toEqual({
      email: 'test@email.org',
      isAdmin: true,
    });
  });

  it('should throw HttpError with 401 when request.user is missing', async () => {
    const controller = new UsersController();
    const mockReq = {} as unknown as express.Request;

    try {
      await controller.getUserInfo(mockReq);
      expect.fail('Expected getUserInfo to throw');
    } catch (error: unknown) {
      expect(error).toBeInstanceOf(HttpError);
      const httpError = error as HttpError;
      expect(httpError.status).toBe(401);
      expect(httpError.message).toBe('Unauthorized');
    }
  });
});
