import { provideHttpClient, withInterceptors } from '@angular/common/http';
import type { ApplicationConfig } from '@angular/core';

export const appConfig: ApplicationConfig = {
  providers: [provideHttpClient(withInterceptors([
    (request, next) => next(request.clone({ timeout: 20000 })),
  ]))],
};
