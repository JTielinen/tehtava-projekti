import { Routes } from '@angular/router';
import { HelloWorldComponent } from './hello-world/hello-world';
import { PageNotFoundComponent } from './page-not-found/page-not-found';

export const routes: Routes = [
  { path: 'hello', component: HelloWorldComponent },
  { path: '', redirectTo: '/hello', pathMatch: 'full' },
  { path: '**', component: PageNotFoundComponent }
];