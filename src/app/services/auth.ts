import { Injectable } from '@angular/core';
import { BehaviorSubject } from 'rxjs';

@Injectable({
  providedIn: 'root'
})
export class AuthService {
  userEmail: BehaviorSubject<string> = new BehaviorSubject<string>('');

  constructor() { }

  login(email: string): void {
    this.userEmail.next(email);
  }

  logout(): void {
    this.userEmail.next('');
  }

  checkLoggedIn() {
    return this.userEmail.asObservable();
  }
}
