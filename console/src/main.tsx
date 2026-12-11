import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { ApiError } from '@/lib/api'
import { ConfirmProvider } from '@/lib/feedback'
import { applyTheme } from '@/lib/theme'
import { Toaster } from '@/components/ui/toast'
import { TooltipProvider } from '@/components/ui/tooltip'
import { ready } from '@/app/boot'
import { preloadHome } from '@/app/shell'
import App from './App'
import './index.css'

applyTheme()

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      staleTime: 5000,
      retry: (n, e) => n < 2 && !(e instanceof ApiError && e.status >= 400 && e.status < 500),
    },
  },
})

ready.then(async ([first, sso]) => {
  if (first.signed) await preloadHome()
  createRoot(document.getElementById('root')!).render(
    <StrictMode>
      <QueryClientProvider client={queryClient}>
        <TooltipProvider>
          <Toaster>
            <ConfirmProvider>
              <App first={first} sso={sso} />
            </ConfirmProvider>
          </Toaster>
        </TooltipProvider>
      </QueryClientProvider>
    </StrictMode>,
  )
})
