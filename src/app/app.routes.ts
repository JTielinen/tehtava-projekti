import { Routes } from '@angular/router';
import { HelloWorldComponent } from './hello-world/hello-world';
import { PageNotFoundComponent } from './page-not-found/page-not-found';
import { CalculatorComponent } from './calculator/calculator';

export const routes: Routes = [
  { path: 'hello', component: HelloWorldComponent },
  { path: 'calculator', component: CalculatorComponent },
  { path: '', redirectTo: '/calculator', pathMatch: 'full' },
  { path: '**', component: PageNotFoundComponent }
];