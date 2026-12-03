import { UnauthorizedException } from '@nestjs/common';
import { StaticKeyResolver } from '@eventpulse/tenant-auth';
import { ApiKeyGuard } from './api-key.guard.js';

const ctx = (headers: any, req: any = { headers }) => ({ switchToHttp: () => ({ getRequest: () => req }) }) as any;

const guard = new ApiKeyGuard(new StaticKeyResolver(new Map([['k1', 't1']])));

describe('ApiKeyGuard', () => {
  it('sets tenantId for a valid key', async () => {
    const req: any = { headers: { authorization: 'Bearer k1' } };
    expect(await guard.canActivate(ctx(null, req))).toBe(true);
    expect(req.tenantId).toBe('t1');
  });

  it('rejects missing header', async () => {
    await expect(guard.canActivate(ctx({}))).rejects.toBeInstanceOf(UnauthorizedException);
  });

  it('rejects wrong key', async () => {
    await expect(guard.canActivate(ctx({ authorization: 'Bearer zz' }))).rejects.toBeInstanceOf(UnauthorizedException);
  });

  it('S5-F1: a tenant already set by the limits middleware is kept, without resolving again', async () => {
    const resolve = vi.fn();
    const g = new ApiKeyGuard({ resolve } as any);
    const req: any = { headers: { authorization: 'Bearer k1' }, tenantId: 't1' };
    expect(await g.canActivate(ctx(null, req))).toBe(true);
    expect(req.tenantId).toBe('t1');
    expect(resolve).not.toHaveBeenCalled();
  });
});
